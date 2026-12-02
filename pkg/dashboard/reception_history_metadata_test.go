package dashboard

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

func maximumReceptionMetadata() ReceptionMetadata {
	m := receptionTestMetadata()
	for i := range maxReceptionSources {
		m.Sources = append(m.Sources, ReceptionSource{Generation: math.MaxUint64 - uint64(maxReceptionSources) + uint64(i),
			StartedAt: m.PublishedAt.Add(-time.Duration(i) * time.Second), Kind: "prewarm", Retired: false})
	}
	for origin := range m.Ranges {
		for i := range maxReceptionRanges {
			slot := uint64(math.MaxUint64-2*maxReceptionRanges+1) + uint64(2*i)
			m.Ranges[origin] = append(m.Ranges[origin], ReceptionRange{slot, slot})
		}
	}
	c := ReceptionCounter{Value: math.MaxUint64, Saturated: true}
	m.StartupAtCapture = ReceptionStartup{State: "closed", PrefixCutoff: math.MaxUint64, Limited: true,
		Marker: &ReceptionMarker{At: m.PublishedAt, SourceGeneration: math.MaxUint64 - 1, Slot: math.MaxUint64,
			Bankhash: m.Binding.GenesisHash, ReplayAttempt: math.MaxUint64, Rewinds: math.MaxUint64, CompletedIndex: math.MaxUint64},
		Losses: ReceptionLosses{QueueRefusals: c, InvalidInputs: c, RangeRefusals: [3]ReceptionCounter{c, c, c},
			DescriptorEvictions: c, EvictedChunks: c, EvictedRows: c, ChunkRefusals: c}}
	return m
}

func receptionTestPageBodies(t *testing.T, p *PreparedReceptionMetadata) [][]byte {
	t.Helper()
	var pages [][]byte
	for _, d := range p.Manifest().Pages {
		body, ok := p.Page(d.Kind, d.Page)
		if !ok {
			t.Fatal("advertised page unavailable")
		}
		pages = append(pages, []byte(body))
	}
	return pages
}

// This test-only bundle has individually canonical, correctly hashed pages but
// an invalid boundary between them. Never construct production prepared values
// this way: only the complete validator can establish their cross-page order.
func receptionCrossPageTestBundle(t *testing.T, m ReceptionMetadata, kind string) *PreparedReceptionMetadata {
	t.Helper()
	m.Sources, m.Ranges = nil, [3][]ReceptionRange{}
	if strings.HasPrefix(kind, "source_") {
		for i := range 65 {
			m.Sources = append(m.Sources, ReceptionSource{Generation: uint64(i + 1), StartedAt: m.PublishedAt, Kind: "live"})
		}
	} else {
		for i := range 129 {
			m.Ranges[0] = append(m.Ranges[0], ReceptionRange{uint64(i * 2), uint64(i * 2)})
		}
	}
	p, err := PrepareReceptionMetadata(m)
	if err != nil {
		t.Fatal(err)
	}
	var last ReceptionMetadataPage
	if len(p.pages) != 2 || json.Unmarshal([]byte(p.pages[1]), &last) != nil {
		t.Fatal("two-page fixture invalid")
	}
	switch kind {
	case "source_equal":
		last.Sources[0].Generation = 64
	case "source_reversed":
		last.Sources[0].Generation = 63
	case "range_overlap":
		last.Ranges[0] = ReceptionRange{254, 254}
	case "range_adjacent":
		last.Ranges[0] = ReceptionRange{255, 255}
	default:
		t.Fatal("unknown cross-page fixture")
	}
	page, err := json.Marshal(last)
	if err != nil {
		t.Fatal(err)
	}
	p.pages[1] = string(page)
	p.manifest.Pages[1].Digest, p.manifest.Pages[1].Bytes = receptionDigest(page), uint64(len(page))
	p.manifest.Digest, err = receptionMetadataDigest(p.manifest)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(p.manifest)
	if err != nil {
		t.Fatal(err)
	}
	p.body, p.bytes = string(body), len(body)+receptionPageBytes(p.manifest.Pages)
	if _, err := decodeReceptionMetadataManifest(body); err != nil {
		t.Fatal("manifest must remain valid", err)
	}
	for i, d := range p.manifest.Pages {
		if _, err := DecodeReceptionMetadataPage(p.manifest, d.Kind, d.Page, []byte(p.pages[i])); err != nil {
			t.Fatal("individual page must remain valid", err)
		}
	}
	return p
}

func TestReceptionMetadataValidatedCompletion(t *testing.T) {
	p, err := PrepareReceptionMetadata(maximumReceptionMetadata())
	if err != nil {
		t.Fatal(err)
	}
	m, input := p.Manifest(), receptionTestPageBodies(t, p)
	var pages [maxReceptionPages]receptionValidatedMetadataPage
	for i := range input {
		pages[i], err = decodeReceptionMetadataPageForCache(m, i, input[i])
		if err != nil {
			t.Fatal(err)
		}
		input[i][0] = 'x' // The validated immutable body must own its bytes.
	}
	m.Pages[0].Digest, m.StartupAtCapture.Marker.Bankhash = "changed", "changed"
	got, err := finishReceptionMetadata(p.Body(), pages[:])
	if err != nil || got.Body() != p.Body() || got.EncodedBytes() != p.EncodedBytes() || !reflect.DeepEqual(got.Manifest(), p.Manifest()) {
		t.Fatal("completed maximum bundle changed", err)
	}
	for i, d := range p.manifest.Pages {
		body, ok := got.Page(d.Kind, d.Page)
		if !ok || body != p.pages[i] {
			t.Fatal("completion changed original canonical page", i)
		}
	}
	copy := got.Manifest()
	copy.Pages[0].Digest, copy.StartupAtCapture.Marker.Bankhash = "changed", "changed"
	if !reflect.DeepEqual(got.Manifest(), p.Manifest()) {
		t.Fatal("completed manifest aliases returned values")
	}
	for name, change := range map[string]func(*[maxReceptionPages]receptionValidatedMetadataPage){
		"unvalidated": func(pages *[maxReceptionPages]receptionValidatedMetadataPage) {
			pages[0] = receptionValidatedMetadataPage{}
		},
		"wrong_index": func(pages *[maxReceptionPages]receptionValidatedMetadataPage) { pages[0] = pages[1] },
		"wrong_manifest": func(pages *[maxReceptionPages]receptionValidatedMetadataPage) {
			pages[0].manifestDigest = strings.Repeat("0", 64)
		},
		"changed_body": func(pages *[maxReceptionPages]receptionValidatedMetadataPage) {
			pages[0].body = " " + pages[0].body[1:]
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := pages
			change(&bad)
			if _, err := finishReceptionMetadata(p.Body(), bad[:]); err == nil {
				t.Fatal("invalid validated-page binding accepted")
			}
		})
	}
}

func TestReceptionWireTypedMaxima(t *testing.T) {
	m := maximumReceptionMetadata()
	p, err := PrepareReceptionMetadata(m)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.manifest.Pages) != 52 {
		t.Fatalf("pages = %d, want 52", len(p.manifest.Pages))
	}
	counts := [4]int{}
	pages := receptionTestPageBodies(t, p)
	for i, d := range p.manifest.Pages {
		decoded, err := DecodeReceptionMetadataPage(p.Manifest(), d.Kind, d.Page, pages[i])
		if err != nil || decoded.Revision != math.MaxUint64 || len(pages[i]) > MaxReceptionMetadataPageBytes ||
			d.Digest != receptionDigest(pages[i]) || int(d.Bytes) != len(pages[i]) {
			t.Fatalf("maximum page %d refused or changed: %v", i, err)
		}
		counts[receptionKindIndex(d.Kind)] += d.Count
	}
	if counts != [4]int{256, 2048, 2048, 2048} {
		t.Fatalf("retained metadata rows = %v", counts)
	}
	restored, err := decodeReceptionMetadata([]byte(p.Body()), pages)
	if err != nil || restored.Body() != p.Body() || restored.EncodedBytes() != p.EncodedBytes() {
		t.Fatal("full bundle roundtrip differs")
	}
	for i, d := range p.manifest.Pages {
		body, ok := restored.Page(d.Kind, d.Page)
		if !ok || body != string(pages[i]) {
			t.Fatal("full decoder changed original maximum page", i)
		}
	}
	r := receptionTestRoot(t, m)
	r.ConsumedThrough = math.MaxUint64
	first, last := uint64(math.MaxUint64-maxReceptionChunks*128+1), uint64(math.MaxUint64)
	r.SourceBounds, r.CacheBounds = ReceptionSequenceBounds{&first, &last}, ReceptionSequenceBounds{&first, &last}
	body, err := PrepareReceptionHistoryRoot(r)
	if err != nil || len(body) > MaxReceptionRootBytes {
		t.Fatalf("maximum root rejected: %v", err)
	}
	if _, err := decodeReceptionHistoryRoot([]byte(body)); err != nil {
		t.Fatal(err)
	}
	total := len(body) + receptionPageBytes(p.manifest.Pages)
	if total > MaxReceptionMetadataBytes {
		t.Fatalf("full metadata %d exceeds %d", total, MaxReceptionMetadataBytes)
	}
	chunks := receptionTestChunks()
	if len(chunks) != 256 || ValidateReceptionChunkDescriptors(chunks) != nil {
		t.Fatal("maximum chunk index refused")
	}
	var indexed int
	for first := 0; first < len(chunks); first += 8 {
		index := ReceptionHistoryIndex{RecordingID: r.RecordingID, CacheBounds: r.CacheBounds, Chunks: chunks[first : first+8]}
		if first > 0 {
			index.After = chunks[first-1].LastSequence
		}
		body, err := PrepareReceptionHistoryIndex(index)
		if err != nil || len(body) > MaxReceptionRootBytes {
			t.Fatal("maximum index page refused")
		}
		got, err := decodeReceptionHistoryIndex([]byte(body))
		if err != nil || !reflect.DeepEqual(got.Chunks, index.Chunks) {
			t.Fatal("index rows lost")
		}
		indexed += len(got.Chunks)
	}
	if indexed != 256 {
		t.Fatal("not all chunk descriptors retained")
	}
	// This counts this codec's owned metadata only. The future A2 source/node
	// graph still owes two native generations + encoded-only cache + replies;
	// A1's separate three-full-generation model is not a substitute. Likewise,
	// reader bodies/parsed rows/GC overlap must still fit the reader's 64 MiB.
	one := uintptr(p.EncodedBytes()) + unsafe.Sizeof(*p) + uintptr(cap(p.pages))*unsafe.Sizeof("") +
		uintptr(cap(p.manifest.Pages))*unsafe.Sizeof(ReceptionMetadataPageDescriptor{}) + unsafe.Sizeof(ReceptionMarker{})
	// Charge detached digest strings as well as their string headers; the
	// canonical manifest contains separate encoded copies of these bytes.
	one += uintptr(len(p.manifest.Binding.RunID) + len(p.manifest.Binding.GenesisHash) + len(p.manifest.Digest) + len(p.manifest.StartupAtCapture.Marker.Bankhash))
	for _, d := range p.manifest.Pages {
		one += uintptr(len(d.Kind) + len(d.Digest))
	}
	construction := uintptr(cap(m.Sources))*unsafe.Sizeof(ReceptionSource{}) + unsafe.Sizeof(ReceptionMarker{})
	construction += uintptr(len(m.Binding.RunID) + len(m.Binding.GenesisHash) + len(m.StartupAtCapture.Marker.Bankhash))
	for _, source := range m.Sources {
		construction += uintptr(len(source.Kind))
	}
	for _, rows := range m.Ranges {
		construction += uintptr(cap(rows)) * unsafe.Sizeof(ReceptionRange{})
	}
	threeBundles := 3*one + construction + maxReceptionChunks*(unsafe.Sizeof(ReceptionChunkDescriptor{})+64) + MaxReceptionMetadataPageBytes + MaxReceptionRootBytes
	if threeBundles > 3<<20 {
		t.Fatalf("metadata-only owned-layout subtotal %d exceeds candidate 3 MiB", threeBundles)
	}
	t.Logf("root=%d pages=%d metadata_total=%d one_bundle_encoded=%d metadata_only_layout_subtotal=%d; aggregate 32/64 MiB and runtime heap/RSS NOT proven", len(body), len(pages), total, p.EncodedBytes(), threeBundles)
}

func TestReceptionMetadataCanonicalAndTamper(t *testing.T) {
	m := receptionTestMetadata()
	m.Sources = []ReceptionSource{{Generation: 1, StartedAt: m.PublishedAt, Kind: "live"}}
	m.Ranges[0] = []ReceptionRange{{0, 0}, {2, math.MaxUint64}}
	p, err := PrepareReceptionMetadata(m)
	if err != nil {
		t.Fatal(err)
	}
	pages := receptionTestPageBodies(t, p)
	if _, err := decodeReceptionMetadata([]byte(p.Body()), pages); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string][]byte{
		"manifest_duplicate":     []byte(strings.Replace(p.Body(), `"revision":"18446744073709551615"`, `"revision":"18446744073709551615","revision":"18446744073709551615"`, 1)),
		"manifest_unknown":       []byte(strings.Replace(p.Body(), `"pages":`, `"unknown":false,"pages":`, 1)),
		"manifest_missing_false": []byte(strings.Replace(p.Body(), `"limited":false,`, "", 1)),
		"manifest_null_counter":  []byte(strings.Replace(p.Body(), `"value":"0"`, `"value":null`, 1)),
		"manifest_cap":           bytes.Repeat([]byte{' '}, MaxReceptionRootBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeReceptionMetadataManifest(bad); err == nil {
				t.Fatal("invalid manifest accepted")
			}
		})
	}
	for name, bad := range map[string][]byte{
		"page_duplicate":    []byte(strings.Replace(string(pages[0]), `"page":0`, `"page":0,"page":0`, 1)),
		"page_missing_zero": []byte(strings.Replace(string(pages[0]), `"page":0,`, "", 1)),
		"page_extra":        []byte(strings.Replace(string(pages[0]), `"kind":"sources"`, `"kind":"sources","extra":0`, 1)),
		"row_leading_zero":  []byte(strings.Replace(string(pages[0]), `["1",`, `["01",`, 1)),
		"row_null_false":    []byte(strings.Replace(string(pages[0]), `,false]`, `,null]`, 1)),
		"row_missing_false": []byte(strings.Replace(string(pages[0]), `,false]`, `]`, 1)),
		"row_extra":         []byte(strings.Replace(string(pages[0]), `,false]`, `,false,0]`, 1)),
		"page_cap":          bytes.Repeat([]byte{' '}, MaxReceptionMetadataPageBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			var page ReceptionMetadataPage
			if json.Unmarshal(bad, &page) == nil {
				t.Fatal("invalid page accepted")
			}
		})
	}
	manifest := p.Manifest()
	if _, err := DecodeReceptionMetadataPage(manifest, "sources", 1, pages[0]); err == nil {
		t.Fatal("wrong requested page accepted")
	}
	bad := append([]byte(nil), pages[0]...)
	bad[len(bad)-1] = ' '
	if _, err := DecodeReceptionMetadataPage(manifest, "sources", 0, bad); err == nil {
		t.Fatal("digest mismatch accepted")
	}
	manifest.Revision--
	manifest.Digest, err = receptionMetadataDigest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeReceptionMetadataPage(manifest, "sources", 0, pages[0]); err == nil {
		t.Fatal("wrong capture revision accepted")
	}
	if _, err := decodeReceptionMetadata([]byte(p.Body()), pages[:1]); err == nil {
		t.Fatal("missing page accepted")
	}
	if _, err := decodeReceptionMetadata([]byte(p.Body()), append(pages, pages[0])); err == nil {
		t.Fatal("extra page accepted")
	}
}

func TestReceptionMetadataCrossPageAndLimits(t *testing.T) {
	for name, change := range map[string]func(*ReceptionMetadata){
		"257_sources":         func(m *ReceptionMetadata) { m.Sources = append(m.Sources, m.Sources[0]) },
		"2049_ranges":         func(m *ReceptionMetadata) { m.Ranges[0] = append(m.Ranges[0], m.Ranges[0][0]) },
		"duplicate_source":    func(m *ReceptionMetadata) { m.Sources[64].Generation = m.Sources[63].Generation },
		"adjacent_cross_page": func(m *ReceptionMetadata) { m.Ranges[0][128].First = m.Ranges[0][127].Last + 1 },
		"overlap_cross_page":  func(m *ReceptionMetadata) { m.Ranges[0][128].First = m.Ranges[0][127].Last },
		"bad_range":           func(m *ReceptionMetadata) { m.Ranges[0][0].First++ },
		"kind":                func(m *ReceptionMetadata) { m.Sources[0].Kind = "repair" },
		"zero_revision":       func(m *ReceptionMetadata) { m.Revision = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			m := maximumReceptionMetadata()
			change(&m)
			if _, err := PrepareReceptionMetadata(m); err == nil {
				t.Fatal("invalid metadata accepted")
			}
		})
	}
	p, err := PrepareReceptionMetadata(maximumReceptionMetadata())
	if err != nil {
		t.Fatal(err)
	}
	pages := receptionTestPageBodies(t, p)
	m := p.Manifest()
	var second ReceptionMetadataPage
	if err := json.Unmarshal(pages[1], &second); err != nil {
		t.Fatal(err)
	}
	// Both individual pages are valid and every digest is recomputed. Only the
	// complete-bundle ordering check can catch this duplicated source boundary.
	second.Sources[0].Generation--
	pages[1], err = json.Marshal(second)
	if err != nil {
		t.Fatal(err)
	}
	m.Pages[1].Digest, m.Pages[1].Bytes = receptionDigest(pages[1]), uint64(len(pages[1]))
	m.Digest, err = receptionMetadataDigest(m)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeReceptionMetadataPage(m, "sources", 1, pages[1]); err != nil {
		t.Fatal("individual valid page should decode")
	}
	if _, err := decodeReceptionMetadata(body, pages); err == nil {
		t.Fatal("cross-page duplicate accepted")
	}
	// Declared payload sizes are bounded before summing, even when each field
	// is a syntactically valid full-width uint64.
	for _, value := range []uint64{MaxReceptionMetadataPageBytes + 1, math.MaxUint64} {
		bad := p.Manifest()
		bad.Pages[0].Bytes = value
		bad.Digest, err = receptionMetadataDigest(bad)
		if err != nil {
			t.Fatal(err)
		}
		if validateReceptionMetadataManifest(bad) == nil {
			t.Fatal("oversized declared page accepted")
		}
	}
	bad := p.Manifest()
	for i := range bad.Pages {
		bad.Pages[i].Bytes = MaxReceptionMetadataPageBytes
	}
	bad.Digest, err = receptionMetadataDigest(bad)
	if err != nil || validateReceptionMetadataManifest(bad) == nil {
		t.Fatal("52 maximum-size pages accepted above total cap")
	}
	// Keep each declared page in bounds and place the complete manifest/pages
	// exactly one byte over the aggregate limit, including the digest field.
	for range 8 {
		encoded, err := json.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		remaining := MaxReceptionMetadataBytes + 1 - len(encoded) - len(bad.Pages)
		for i := range bad.Pages {
			extra := min(remaining, MaxReceptionMetadataPageBytes-1)
			bad.Pages[i].Bytes = uint64(1 + extra)
			remaining -= extra
		}
		bad.Digest, err = receptionMetadataDigest(bad)
		if err != nil {
			t.Fatal(err)
		}
	}
	encoded, err := json.Marshal(bad)
	if err != nil || len(encoded)+receptionPageBytes(bad.Pages) != MaxReceptionMetadataBytes+1 {
		t.Fatal("cap+1 fixture is not exact")
	}
	if validateReceptionMetadataManifest(bad) == nil {
		t.Fatal("aggregate cap+1 accepted")
	}
}

func TestReceptionMetadataDetachmentAndBodyFree(t *testing.T) {
	m := maximumReceptionMetadata()
	p, err := PrepareReceptionMetadata(m)
	if err != nil {
		t.Fatal(err)
	}
	before, pages := p.Body(), receptionTestPageBodies(t, p)
	m.Sources[0].Kind, m.Ranges[0][0].First, m.StartupAtCapture.Marker.Slot = "changed", 0, 0
	copy := p.Manifest()
	copy.Pages[0].Digest, copy.StartupAtCapture.Marker.Bankhash = "changed", "changed"
	if p.Body() != before || p.Manifest().Pages[0].Digest == "changed" || p.Manifest().StartupAtCapture.Marker.Bankhash == "changed" {
		t.Fatal("caller mutation reached prepared metadata")
	}
	for i, d := range p.Manifest().Pages {
		body, ok := p.Page(d.Kind, d.Page)
		if !ok || body != string(pages[i]) {
			t.Fatal("caller mutation reached page")
		}
	}
	var nilPrepared *PreparedReceptionMetadata
	if nilPrepared.Body() != "" || nilPrepared.EncodedBytes() != 0 {
		t.Fatal("disabled metadata performed preparation")
	}
	if _, ok := nilPrepared.Page("sources", 0); ok {
		t.Fatal("disabled metadata returned a page")
	}
	if _, ok := p.Page("sources", 4); ok {
		t.Fatal("nonexistent page returned")
	}
	var inspect func(reflect.Type)
	inspect = func(typ reflect.Type) {
		if typ == reflect.TypeOf(time.Time{}) {
			return
		}
		if strings.Contains(typ.PkgPath(), "/turbine") || typ.Kind() == reflect.Interface || typ == reflect.TypeOf(json.RawMessage{}) {
			t.Fatalf("retained wire graph can reference native/source/opaque data: %v", typ)
		}
		switch typ.Kind() {
		case reflect.Pointer, reflect.Array, reflect.Slice:
			inspect(typ.Elem())
		case reflect.Struct:
			for i := 0; i < typ.NumField(); i++ {
				inspect(typ.Field(i).Type)
			}
		case reflect.String, reflect.Bool, reflect.Int, reflect.Uint64:
		default:
			t.Fatalf("unexpected retained type %v", typ)
		}
	}
	for _, typ := range []reflect.Type{reflect.TypeOf(ReceptionMetadata{}), reflect.TypeOf(PreparedReceptionMetadata{}), reflect.TypeOf(receptionValidatedMetadataPage{}), reflect.TypeOf(ReceptionHistoryRoot{}), reflect.TypeOf(ReceptionHistoryIndex{})} {
		inspect(typ)
	}
}

func receptionChunkFixture(t *testing.T, first uint64, count int, maximum bool) PreparedReceptionChunk {
	t.Helper()
	var wire receptionChunkWire
	wire.First, wire.Last, wire.Columns = first, first+uint64(count-1), receptionChunkColumns[:]
	wire.Rows.count = count
	at := time.Date(2000, 1, 2, 3, 4, 5, 0, time.UTC)
	var root solana.Hash
	if maximum {
		at = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
		for i := range root {
			root[i] = 255
		}
	}
	for i := 0; i < count; i++ {
		r := receptionChunkRow{Sequence: first + uint64(i), At: at, Source: 1, Origin: 1, Root: root}
		if maximum {
			r.Source, r.Slot, r.Index, r.FEC = math.MaxUint64, math.MaxUint64, math.MaxUint32, math.MaxUint32
			r.Version, r.Variant, r.Origin = math.MaxUint16, math.MaxUint8, 3
		}
		wire.Rows.values[i] = r
	}
	body, err := json.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	d := ReceptionChunkDescriptor{FirstSequence: first, LastSequence: wire.Last, Count: uint64(count), MinAt: at, MaxAt: at,
		Digest: receptionDigest(body), Bytes: uint64(len(body))}
	p, err := PrepareReceptionHistoryChunk(d, string(body))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReceptionChunkCanonicalMaximum(t *testing.T) {
	p := receptionChunkFixture(t, math.MaxUint64-127, 128, true)
	if len(p.Body()) != MaxReceptionCanonicalChunkBytes || len(p.Body()) >= MaxReceptionChunkBytes ||
		p.Descriptor().LastSequence != math.MaxUint64 || unsafe.Sizeof(receptionChunkRow{}) > 96 {
		t.Fatalf("maximum bytes=%d row=%d", len(p.Body()), unsafe.Sizeof(receptionChunkRow{}))
	}
	for _, size := range []int{MaxReceptionCanonicalChunkBytes + 1, MaxReceptionChunkBytes + 1} {
		body := strings.Repeat(" ", size)
		d := p.Descriptor()
		d.Digest, d.Bytes = receptionDigest([]byte(body)), uint64(len(body))
		if _, err := PrepareReceptionHistoryChunk(d, body); err == nil {
			t.Fatal("oversized body accepted")
		}
	}
	d := p.Descriptor()
	d.Digest = strings.Repeat("0", 64)
	if _, err := PrepareReceptionHistoryChunk(d, p.Body()); err == nil {
		t.Fatal("digest mismatch accepted")
	}
	d = p.Descriptor()
	d.MinAt = d.MinAt.Add(-time.Nanosecond)
	if _, err := PrepareReceptionHistoryChunk(d, p.Body()); err == nil {
		t.Fatal("descriptor date mismatch accepted")
	}
	d = p.Descriptor()
	d.Count, d.LastSequence = 127, d.LastSequence-1
	if _, err := PrepareReceptionHistoryChunk(d, p.Body()); err == nil {
		t.Fatal("descriptor count mismatch accepted")
	}
	if p.Descriptor().Count != 128 || p.Descriptor().LastSequence != math.MaxUint64 || len(p.Body()) != MaxReceptionCanonicalChunkBytes {
		t.Fatal("descriptor copy changed prepared value")
	}
	pair := receptionChunkFixture(t, 1, 2, false)
	var changed receptionChunkWire
	if err := json.Unmarshal([]byte(pair.Body()), &changed); err != nil {
		t.Fatal(err)
	}
	changed.Rows.values[1].Sequence++
	body, err := json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	d = pair.Descriptor()
	d.Digest, d.Bytes = receptionDigest(body), uint64(len(body))
	if _, err := PrepareReceptionHistoryChunk(d, string(body)); err == nil {
		t.Fatal("noncontiguous tuple sequences accepted")
	}
}

type receptionRawChunkTest struct {
	First   uint64            `json:"first_sequence,string"`
	Last    uint64            `json:"last_sequence,string"`
	Columns []string          `json:"columns"`
	Rows    []json.RawMessage `json:"rows"`
}

func TestReceptionChunkStrictTuples(t *testing.T) {
	p := receptionChunkFixture(t, 1, 1, false)
	changes := map[string]func([]json.RawMessage) []json.RawMessage{
		"short":            func(r []json.RawMessage) []json.RawMessage { return r[:9] },
		"long":             func(r []json.RawMessage) []json.RawMessage { return append(r, json.RawMessage("0")) },
		"numeric_sequence": func(r []json.RawMessage) []json.RawMessage { r[0] = json.RawMessage("1"); return r },
		"zero_sequence":    func(r []json.RawMessage) []json.RawMessage { r[0] = json.RawMessage(`"0"`); return r },
		"leading_zero":     func(r []json.RawMessage) []json.RawMessage { r[0] = json.RawMessage(`"01"`); return r },
		"uint64_overflow": func(r []json.RawMessage) []json.RawMessage {
			r[3] = json.RawMessage(`"18446744073709551616"`)
			return r
		},
		"zero_source":      func(r []json.RawMessage) []json.RawMessage { r[2] = json.RawMessage(`"0"`); return r },
		"null_slot":        func(r []json.RawMessage) []json.RawMessage { r[3] = json.RawMessage("null"); return r },
		"null_index":       func(r []json.RawMessage) []json.RawMessage { r[4] = json.RawMessage("null"); return r },
		"index_overflow":   func(r []json.RawMessage) []json.RawMessage { r[4] = json.RawMessage("4294967296"); return r },
		"fraction":         func(r []json.RawMessage) []json.RawMessage { r[5] = json.RawMessage("1.5"); return r },
		"version_overflow": func(r []json.RawMessage) []json.RawMessage { r[6] = json.RawMessage("65536"); return r },
		"variant_overflow": func(r []json.RawMessage) []json.RawMessage { r[7] = json.RawMessage("256"); return r },
		"origin":           func(r []json.RawMessage) []json.RawMessage { r[8] = json.RawMessage(`"repair"`); return r },
		"root":             func(r []json.RawMessage) []json.RawMessage { r[9] = json.RawMessage(`"111"`); return r },
		"offset_date": func(r []json.RawMessage) []json.RawMessage {
			r[1] = json.RawMessage(`"2000-01-02T03:04:05+00:00"`)
			return r
		},
		"zero_date": func(r []json.RawMessage) []json.RawMessage {
			r[1] = json.RawMessage(`"0001-01-01T00:00:00Z"`)
			return r
		},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			var wire receptionRawChunkTest
			if err := json.Unmarshal([]byte(p.Body()), &wire); err != nil {
				t.Fatal(err)
			}
			var row []json.RawMessage
			if err := json.Unmarshal(wire.Rows[0], &row); err != nil {
				t.Fatal(err)
			}
			changed, err := json.Marshal(change(row))
			if err != nil {
				t.Fatal(err)
			}
			wire.Rows[0] = changed
			body, err := json.Marshal(wire)
			if err != nil {
				t.Fatal(err)
			}
			d := p.Descriptor()
			d.Digest, d.Bytes = receptionDigest(body), uint64(len(body))
			if _, err := PrepareReceptionHistoryChunk(d, string(body)); err == nil {
				t.Fatal("malformed tuple accepted")
			}
		})
	}
	for name, change := range map[string]func(string) string{
		"duplicate_key":   func(s string) string { return strings.Replace(s, "{", `{"first_sequence":"1",`, 1) },
		"extra_key":       func(s string) string { return strings.Replace(s, "{", `{"extra":0,`, 1) },
		"whitespace":      func(s string) string { return s + "\n" },
		"trailing":        func(s string) string { return s + "{}" },
		"missing_columns": func(s string) string { return strings.Replace(s, `"columns":[`, `"old_columns":[`, 1) },
		"extra_column": func(s string) string {
			return strings.Replace(s, `"authenticated_fec_root"]`, `"authenticated_fec_root","extra"]`, 1)
		},
		"short_columns": func(s string) string { return strings.Replace(s, `"sequence","at",`, `"sequence",`, 1) },
		"empty_rows":    func(s string) string { return s[:strings.Index(s, `"rows":`)] + `"rows":[]}` },
	} {
		t.Run(name, func(t *testing.T) {
			body := change(p.Body())
			if body == p.Body() {
				t.Fatal("mutation did not change bytes")
			}
			d := p.Descriptor()
			d.Digest, d.Bytes = receptionDigest([]byte(body)), uint64(len(body))
			if _, err := PrepareReceptionHistoryChunk(d, body); err == nil {
				t.Fatal("noncanonical chunk accepted")
			}
		})
	}
	var wire receptionRawChunkTest
	if err := json.Unmarshal([]byte(p.Body()), &wire); err != nil {
		t.Fatal(err)
	}
	for len(wire.Rows) < 129 {
		wire.Rows = append(wire.Rows, wire.Rows[0])
	}
	body, err := json.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	d := p.Descriptor()
	d.Digest, d.Bytes = receptionDigest(body), uint64(len(body))
	if _, err := PrepareReceptionHistoryChunk(d, string(body)); err == nil {
		t.Fatal("129 rows accepted")
	}
}

func TestReceptionChunkActualSourceBytes(t *testing.T) {
	at := time.Now()
	h, err := turbine.NewShredHistory(turbine.ShredHistoryBinding{RunID: "chunk-codec", NodeStartedAt: at, GenesisHash: solana.Hash{1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.CloseAfterProducers() })
	source, ok := h.RegisterSource(turbine.ShredHistoryLive, at)
	if !ok {
		t.Fatal("source registration failed")
	}
	for i := range 3 {
		// The authenticated all-zero FEC root and slot zero are legal. These
		// backwards wall dates must not reorder or redress consumer sequences.
		if !source.TryReceipt(turbine.ShredHistoryReceipt{At: at.Add(-time.Duration(i) * time.Second), Origin: turbine.ShredHistoryOrigin(i + 1)}) {
			t.Fatal("source receipt refused")
		}
	}
	source.Retire()
	if !h.CloseAfterProducers() {
		t.Fatal("source did not drain")
	}
	m, ok := h.Metadata()
	if !ok || m.LastSequence != 3 {
		t.Fatal("source rows missing")
	}
	var count uint64
	for _, d := range m.Chunks {
		body, ok := h.ChunkBody(d.FirstSequence, d.LastSequence, d.Digest)
		if !ok {
			t.Fatal("original body unavailable")
		}
		wire := ReceptionChunkDescriptor{FirstSequence: d.FirstSequence, LastSequence: d.LastSequence, Count: d.Count,
			MinAt: d.MinAt, MaxAt: d.MaxAt, Digest: receptionDigest([]byte(body)), Bytes: d.Bytes}
		p, err := PrepareReceptionHistoryChunk(wire, body)
		if err != nil || p.Body() != body || !sameReceptionChunk(p.Descriptor(), wire) {
			t.Fatalf("source changed: %v", err)
		}
		count += p.Descriptor().Count
	}
	if count != 3 {
		t.Fatal("source codec dropped occurrences")
	}
}
