package loader

import (
	"bytes"
	"debug/elf"
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/fixtures"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/sbpfver"
	"github.com/stretchr/testify/require"
)

func TestLoaderV2Urem32Reg(t *testing.T) {
	// Reuse a three-slot ELF with no relocations. Keep its final exit.
	image := fixtures.Load(t, "sbpf", "syscall_static_unknown.so")
	file, err := elf.NewFile(bytes.NewReader(image))
	require.NoError(t, err)
	section := file.Section(".text")
	require.NotNil(t, section)
	require.Equal(t, uint64(3*sbpf.SlotSize), section.Size)
	text := image[section.Offset : section.Offset+section.Size]
	binary.LittleEndian.PutUint32(image[elf64FlagsOffset:], sbpfver.SbpfVersionV2)
	binary.LittleEndian.PutUint64(text, uint64(sbpf.OpMov64Imm)|0xffffffff<<32)         // mov64 r0, -1
	binary.LittleEndian.PutUint64(text[sbpf.SlotSize:], uint64(sbpf.OpUrem32Reg)|2<<12) // urem32 r0, r2

	f := features.NewFeaturesDefault()
	f.EnableFeature(features.EnableSbpfV2DeploymentAndExecution, 0)
	l, err := NewLoaderWithSyscalls(image, nil, true, f)
	require.NoError(t, err)
	program, err := l.Load()
	require.NoError(t, err)
	require.Equal(t, uint32(sbpfver.SbpfVersionV2), program.SbpfVersion.Version)
	require.NoError(t, program.Verify())

	// r2 starts at the instruction data address. Its low word is the offset.
	run := func(offset uint64) (uint64, error) {
		meter := cu.NewComputeMeter(10)
		ip := sbpf.NewInterpreter(program, &sbpf.VMOpts{
			ComputeMeter:   &meter,
			Input:          make([]byte, 8),
			InputDataVaddr: sbpf.VaddrInput + offset,
		})
		defer ip.Finish()
		result, _, err := ip.Run()
		return result, err
	}
	t.Run("unsigned remainder", func(t *testing.T) {
		result, err := run(7)
		require.NoError(t, err)
		require.Equal(t, uint64(3), result) // 0xffffffff % 7
	})
	t.Run("zero low word", func(t *testing.T) {
		_, err := run(0)
		require.ErrorIs(t, err, sbpf.ExcDivideByZero)
	})
}
