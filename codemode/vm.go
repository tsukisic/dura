package codemode

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"
)

//go:embed quickjs/quickjs.wasm
var quickjsWASM []byte

//go:embed prelude.js
var prelude string

const (
	guestHeapBytes   = 32 * 1024 * 1024
	guestMemoryPages = 768 // 48 MiB, including the QuickJS heap and WASM stack.
	maxBridgeBytes   = 10 * 1024 * 1024
)

type compiledEngine struct {
	runtime  wazero.Runtime
	compiled wazero.CompiledModule
}

var engine = sync.OnceValues(func() (_ compiledEngine, err error) {
	ctx := context.Background()
	runtime := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().
		WithMemoryLimitPages(guestMemoryPages).WithCloseOnContextDone(true))
	defer func() {
		if err != nil {
			_ = runtime.Close(ctx)
		}
	}()
	compiled, err := runtime.CompileModule(ctx, quickjsWASM)
	if err != nil {
		return compiledEngine{}, err
	}
	if _, err = wasi_snapshot_preview1.Instantiate(ctx, runtime); err != nil {
		return compiledEngine{}, err
	}
	// Only the private output callback is installed. The other optional
	// imports trap if the guest invokes them.
	env := runtime.NewHostModuleBuilder("env")
	for _, fn := range compiled.ImportedFunctions() {
		module, symbol, _ := fn.Import()
		if module != "env" {
			continue
		}
		env.NewFunctionBuilder().WithGoModuleFunction(api.GoModuleFunc(func(ctx context.Context, module api.Module, stack []uint64) {
			switch symbol {
			case "host_get_timezone_offset", "host_interrupt":
				stack[0] = 0
			case "host_call":
				v, _ := ctx.Value(outputVMKey{}).(*vm)
				if v == nil || v.module != module {
					panic("QuickJS output callback has no active VM")
				}
				stack[0] = v.captureOutput(stack)
			default:
				panic("disabled QuickJS host import: " + symbol)
			}
		}), fn.ParamTypes(), fn.ResultTypes()).Export(symbol)
	}
	_, err = env.Instantiate(ctx)
	return compiledEngine{runtime, compiled}, err
})

type vm struct {
	ctx        context.Context
	module     api.Module
	controller uint64
	undefined  uint64
	output     scriptOutput
}

type outputVMKey struct{}

func newVM(ctx context.Context) (*vm, error) {
	engine, err := engine()
	if err != nil {
		return nil, err
	}
	// The guest receives no filesystem mounts, environment, sockets or
	// standard input. Each invocation gets its own linear memory and VM.
	module, err := engine.runtime.InstantiateModule(ctx, engine.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, err
	}
	v := &vm{ctx: ctx, module: module}
	v.ctx = context.WithValue(ctx, outputVMKey{}, v)
	if err := v.init(); err != nil {
		v.close()
		return nil, err
	}
	return v, nil
}

func (v *vm) init() error {
	for _, setup := range []struct {
		name string
		args []uint64
	}{
		{"_initialize", nil},
		{"qjs_init", nil},
		{"qjs_set_memory_limit", []uint64{guestHeapBytes}},
		{"qjs_set_max_stack_size", []uint64{512 * 1024}},
	} {
		if _, err := v.call(setup.name, setup.args...); err != nil {
			return err
		}
	}
	var err error
	v.undefined, err = v.call("qjs_get_undefined")
	if err != nil {
		return err
	}
	if err := v.installOutput(); err != nil {
		return err
	}
	v.controller, err = v.eval(prelude)
	return err
}

const outputCallback = "__codemodeOutput"

func (v *vm) installOutput() error {
	name, err := v.alloc([]byte(outputCallback + "\x00"))
	if err != nil {
		return err
	}
	defer v.discard("wasm_free", name)
	function, err := v.call("qjs_new_host_function", name, uint64(len(outputCallback)), 0)
	if err != nil {
		return err
	}
	function, err = v.check(function)
	if err != nil {
		return err
	}
	defer v.discard("qjs_free_value", function)
	global, err := v.call("qjs_get_global")
	if err != nil {
		return err
	}
	defer v.discard("qjs_free_value", global)
	set, err := v.call("qjs_set_prop_string", global, name, function)
	if err == nil && int32(set) < 0 {
		err = v.exception()
	}
	return err
}

// Capture output as it happens. Wazero can close the module mid-execution,
// so a later poll cannot recover output left in the QuickJS heap.
func (v *vm) captureOutput(stack []uint64) uint64 {
	name, ok := v.module.Memory().Read(uint32(stack[0]), uint32(stack[1]))
	if !ok || string(name) != outputCallback || stack[3] != 3 {
		panic("invalid QuickJS output callback")
	}
	limits := [...]uint32{8, maxOutputBytes, 16}
	var args [3]string
	for i, limit := range limits {
		handle, ok := v.module.Memory().ReadUint32Le(uint32(stack[4]) + 4*uint32(i))
		if !ok {
			panic("invalid QuickJS output arguments")
		}
		value, err := v.readString(uint64(handle), limit)
		if err != nil {
			v.output.err = err
			break
		}
		args[i] = string(value)
	}
	if v.output.err == nil {
		v.output.add(args[0], args[1], args[2])
	}
	result, _ := v.call("qjs_dup_value", v.undefined)
	return result
}

func (v *vm) close() { _ = v.module.Close(context.Background()) }

func (v *vm) call(name string, args ...uint64) (uint64, error) {
	values, err := v.module.ExportedFunction(name).Call(v.ctx, args...)
	if v.ctx.Err() != nil {
		return 0, v.ctx.Err()
	}
	if err != nil {
		return 0, fmt.Errorf("QuickJS %s: %w", name, err)
	}
	if len(values) == 0 {
		return 0, nil
	}
	return values[0], nil
}

func (v *vm) alloc(data []byte) (uint64, error) {
	ptr, err := v.call("wasm_malloc", uint64(len(data)))
	if err != nil {
		return 0, err
	}
	if ptr == 0 || !v.module.Memory().Write(uint32(ptr), data) {
		return 0, errors.New("QuickJS memory limit exceeded")
	}
	return ptr, nil
}

func (v *vm) discard(name string, ptr uint64) {
	if ptr != 0 && v.ctx.Err() == nil {
		_, _ = v.call(name, ptr)
	}
}

func (v *vm) eval(source string) (uint64, error) {
	code, err := v.alloc(append([]byte(source), 0))
	if err != nil {
		return 0, err
	}
	defer v.discard("wasm_free", code)
	filename, err := v.alloc([]byte("codemode.js\x00"))
	if err != nil {
		return 0, err
	}
	defer v.discard("wasm_free", filename)
	handle, err := v.call("qjs_eval", code, uint64(len(source)), filename, 0)
	if err != nil {
		return 0, err
	}
	return v.check(handle)
}

func (v *vm) check(handle uint64) (uint64, error) {
	if handle == 0 {
		return 0, errors.New("QuickJS memory limit exceeded")
	}
	failed, err := v.call("qjs_is_exception", handle)
	if err != nil {
		return 0, err
	}
	if failed != 0 {
		v.discard("qjs_free_value", handle)
		return 0, v.exception()
	}
	return handle, nil
}

func (v *vm) exception() error {
	handle, err := v.call("qjs_get_exception")
	if err != nil {
		return err
	}
	defer v.discard("qjs_free_value", handle)
	if handle == 0 {
		return errors.New("JavaScript exception")
	}
	message, err := v.readString(handle, maxTextBytes)
	if err != nil {
		return err
	}
	return errors.New(string(message))
}

func (v *vm) readString(handle uint64, limit uint32) ([]byte, error) {
	sizePtr, err := v.alloc(make([]byte, 4))
	if err != nil {
		return nil, err
	}
	defer v.discard("wasm_free", sizePtr)
	ptr, err := v.call("qjs_get_string_len", handle, sizePtr)
	if err != nil {
		return nil, err
	}
	defer v.discard("qjs_free_cstring", ptr)
	size, ok := v.module.Memory().ReadUint32Le(uint32(sizePtr))
	if !ok || ptr == 0 || size > limit {
		return nil, errors.New("JavaScript bridge string exceeds its byte limit")
	}
	data, ok := v.module.Memory().Read(uint32(ptr), size)
	if !ok {
		return nil, errors.New("could not read JavaScript bridge string")
	}
	return append([]byte(nil), data...), nil
}

func (v *vm) dispatch(message any) (bridgeState, error) {
	var state bridgeState
	data, err := json.Marshal(message)
	if err != nil {
		return state, err
	}
	if len(data) > maxBridgeBytes {
		return state, errors.New("JavaScript bridge message exceeds its byte limit")
	}
	ptr, err := v.alloc(append(data, 0))
	if err != nil {
		return state, err
	}
	defer v.discard("wasm_free", ptr)
	arg, err := v.call("qjs_new_string", ptr, uint64(len(data)))
	if err != nil {
		return state, err
	}
	arg, err = v.check(arg)
	if err != nil {
		return state, err
	}
	defer v.discard("qjs_free_value", arg)
	argv, err := v.alloc(make([]byte, 4))
	if err != nil {
		return state, err
	}
	defer v.discard("wasm_free", argv)
	v.module.Memory().WriteUint32Le(uint32(argv), uint32(arg))
	handle, err := v.call("qjs_call", v.controller, v.undefined, 1, argv)
	if err != nil {
		return state, err
	}
	handle, err = v.check(handle)
	if err != nil {
		return state, err
	}
	defer v.discard("qjs_free_value", handle)
	response, err := v.readString(handle, maxBridgeBytes)
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(response, &state)
	return state, err
}

// One bounded batch lets the host service queued calls even while promise
// chains keep scheduling jobs. Infinite chains still meet the VM deadline.
func (v *vm) drainJobs() (ran bool, err error) {
	for job := range 64 {
		result, err := v.call("qjs_execute_pending_job")
		if err != nil {
			return false, err
		}
		if int32(result) < 0 {
			return false, v.exception()
		}
		if result == 0 {
			return job > 0, nil
		}
	}
	return true, nil
}
