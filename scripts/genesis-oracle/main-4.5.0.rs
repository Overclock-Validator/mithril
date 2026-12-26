// replay-native <genesis.bin> <entries.json> <banks.json>: runs the entries of
// scripts/genesis-oracle's native mode on the bank of Agave v4.5.0.
use {
    base64::{Engine, engine::general_purpose::STANDARD},
    serde_json::{Value, json},
    solana_account::ReadableAccount,
    solana_accounts_db::accounts_db::ACCOUNTS_DB_CONFIG_FOR_TESTING,
    solana_entry::entry::{Entry, create_ticks},
    solana_genesis_config::GenesisConfig,
    solana_runtime::{bank::Bank, leader_schedule_utils, runtime_config::RuntimeConfig},
    std::{env, fs, path::Path, sync::Arc},
};

const REVISION: &str = "889c59a6add6f8f9ee10aa604d8efd93cd788353";

fn state(bank: &Bank) -> Value {
    let mut rows = Vec::new();
    bank.scan_all_accounts(|entry| {
        if let Some((key, a, _slot)) = entry {
            if a.lamports() != 0 {
                rows.push((*key, a));
            }
        }
    })
    .unwrap();
    rows.sort_by_key(|(key, _)| *key);
    let accounts: Vec<_> = rows
        .iter()
        .map(|(key, a)| {
            json!({"pubkey":key.to_string(), "lamports":a.lamports(), "owner":a.owner().to_string(),
            "executable":a.executable(), "data":STANDARD.encode(a.data())})
        })
        .collect();
    if bank.block_id().is_none() {
        // Only needed to read the fields. The bank hash does not cover it.
        bank.set_block_id(Some(bank.hash().into()));
    }
    let fields = bank.get_fields_to_serialize();
    #[allow(deprecated)]
    let mut queue: Vec<_> = fields
        .blockhash_queue
        .get_recent_blockhashes()
        .map(|i| json!({"hash_index":i.0,"hash":i.1.to_string(),"lamports_per_signature":i.2}))
        .collect();
    queue.sort_by_key(|v| std::cmp::Reverse(v["hash_index"].as_u64().unwrap()));
    let mut epochs: Vec<_> = bank.epoch_stakes_map().iter().collect();
    epochs.sort_by_key(|(epoch, _)| **epoch);
    let epochs: Vec<_> = epochs.into_iter().map(|(epoch, s)| {
        let mut votes: Vec<_> = s.stakes().vote_accounts().iter().collect();
        votes.sort_by_key(|(key, _)| **key);
        json!({"epoch":epoch,"total_stake":s.total_stake(),"votes":votes.into_iter().map(|(key,a)| {
            let state = solana_vote_interface::state::VoteStateV4::deserialize(a.account().data(), key).unwrap();
            json!({"vote_account":key.to_string(),"node":a.node_pubkey().to_string(),
                "authorized_voter":s.epoch_authorized_voters().get(key).unwrap().to_string(),"stake":s.vote_account_stake(key),
                "lamports":a.account().lamports(),
                "bls_public_key":state.bls_pubkey_compressed.unwrap().iter().map(|b|format!("{b:02x}")).collect::<String>()})
        }).collect::<Vec<_>>()})
    }).collect();
    json!({"slot":bank.slot(), "bank_hash":bank.hash().to_string(), "last_blockhash":bank.last_blockhash().to_string(),
        "capitalization":bank.capitalization(), "accounts_data_len":bank.calculate_accounts_data_size().unwrap(),
        "lthash":STANDARD.encode(bytemuck::cast_slice::<u16, u8>(&bank.calculate_accounts_lt_hash_for_tests().0.0)), "accounts":accounts, "epoch_stakes":epochs, "recent_blockhashes":queue,
        "slots_per_year":bank.slots_per_year(), "leader":bank.leader_id().to_string(),
        "block_height":bank.block_height(), "transaction_count":bank.transaction_count()})
}

fn main() {
    let args: Vec<String> = env::args().collect();
    assert_eq!(args[1], "replay-native");
    let g = GenesisConfig::load(Path::new(&args[2]).parent().unwrap()).unwrap();
    let input: Vec<Value> = serde_json::from_slice(&fs::read(&args[3]).unwrap()).unwrap();
    // new_for_tests would take the signature fee from the genesis, which a
    // validator does not do.
    let (mut parent, forks) = Bank::new_from_genesis(
        &g,
        Arc::new(RuntimeConfig::default()),
        vec![],
        None,
        ACCOUNTS_DB_CONFIG_FOR_TESTING,
        None,
        None,
        Arc::default(),
        None,
        None,
    )
    .wrap_with_bank_forks_for_tests();
    for tick in create_ticks(g.ticks_per_slot, 0, g.hash()) {
        parent.register_tick_for_test(&tick.hash);
    }
    parent.freeze();
    let genesis = state(&parent);
    let mut blocks = Vec::new();
    for request in input {
        let slot = request["slot"].as_u64().unwrap();
        assert_eq!(slot, parent.slot() + 1);
        assert_eq!(request["parent_slot"].as_u64().unwrap(), parent.slot());
        let (epoch, index) = parent.get_epoch_and_slot_index(slot);
        let leader = leader_schedule_utils::leader_schedule(epoch, &parent).unwrap()[index];
        let bank = Bank::new_from_parent(Arc::clone(&parent), leader, slot);
        let bank = forks
            .write()
            .unwrap()
            .insert(bank)
            .clone_without_scheduler();
        let raw = STANDARD.decode(request["entries"].as_str().unwrap()).unwrap();
        let entries: Vec<Entry> = wincode::deserialize(&raw).unwrap();
        let mut last_hash = parent.last_blockhash();
        let mut transactions = Vec::new();
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(entry.num_hashes, 1);
            assert!(entry.verify(&last_hash));
            last_hash = entry.hash;
            if i + 1 == entries.len() {
                assert!(entry.transactions.is_empty());
                bank.set_tick_height(bank.max_tick_height() - 1);
                bank.register_tick_for_test(&entry.hash);
            } else {
                for tx in &entry.transactions {
                    let tx = tx.clone().into_legacy_transaction().unwrap();
                    tx.verify().unwrap();
                    bank.process_transaction(&tx).unwrap();
                    transactions.push(STANDARD.encode(bincode::serialize(&tx).unwrap()));
                }
            }
        }
        assert!(bank.is_complete());
        let nanos = request["producer_time_nanos"].as_u64().unwrap();
        bank.update_clock_from_footer(nanos.try_into().unwrap());
        bank.freeze();
        blocks.push(json!({"slot":slot,"parent_slot":parent.slot(),"producer_time_nanos":nanos,
            "entries":STANDARD.encode(raw),"transactions":transactions,"frozen":state(&bank)}));
        parent = bank;
    }
    let output = json!({"agave_revision":REVISION,"genesis_hash":g.hash().to_string(),"genesis":genesis,"blocks":blocks});
    fs::write(&args[4], serde_json::to_vec(&output).unwrap()).unwrap();
}
