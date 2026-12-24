package sealevel

import (
	"encoding/base64"
	"fmt"

	"github.com/gagliardetto/solana-go"
)

// The BPF lines of Solana's stable log: "consumed" after every program run and
// "return" after a run that leaves return data set. ExecuteInstruction
// writes the invoke, success and failed lines. Like those, they are written
// only when the caller records logs (SkipStableLogs is false): simulation,
// history capture, or a debug transaction.

func (execCtx *ExecutionCtx) logConsumed(program solana.PublicKey, consumed, available uint64) {
	execCtx.Log.Log(fmt.Sprintf("Program %s consumed %d of %d compute units", program, consumed, available))
}

// logReturn writes the return data set when program finished, whoever set
// it and whether or not program succeeded. The line names the
// program that just ran, not the one that set the data.
func (execCtx *ExecutionCtx) logReturn(program solana.PublicKey) {
	_, data := execCtx.TransactionContext.ReturnData()
	if len(data) > 0 {
		execCtx.Log.Log("Program return: " + program.String() + " " + base64.StdEncoding.EncodeToString(data))
	}
}

// logMessage writes a native program's own diagnostic line, matching Solana's
// ic_msg does, when the caller records logs.
func (execCtx *ExecutionCtx) logMessage(message string) {
	if execCtx.Log != nil && !execCtx.SkipStableLogs {
		execCtx.Log.Log(message)
	}
}
