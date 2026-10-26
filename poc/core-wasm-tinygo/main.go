package main

//go:wasmexport abi_version
func abiVersion() int32 {
	return 1
}

//go:wasmexport version
func version() int32 {
	return 7
}

func main() {}
