package main

import "unsafe"

var canonicalHeap [16 * 1024]uint32
var canonicalNext uint32 = 8

//go:wasmexport cabi_realloc
func cabiRealloc(oldPtr, oldSize, align, newSize uint32) uint32 {
	if newSize == 0 {
		return 0
	}
	if align == 0 {
		align = 1
	}
	start := (canonicalNext + align - 1) &^ (align - 1)
	if start+newSize > uint32(len(canonicalHeap)*4) {
		return 0
	}
	canonicalNext = start + newSize
	return uint32(uintptr(unsafe.Pointer(&canonicalHeap[0]))) + start
}

func writeU32(ptr, value uint32) {
	*(*uint32)(unsafe.Pointer(uintptr(ptr))) = value
}

func copyFrom(ptr, length, destination uint32) {
	for i := uint32(0); i < length; i++ {
		*(*byte)(unsafe.Pointer(uintptr(destination + i))) = *(*byte)(unsafe.Pointer(uintptr(ptr + i)))
	}
}

func allocateString(value string) (uint32, uint32) {
	ptr := cabiRealloc(0, 0, 1, uint32(len(value)))
	for i := 0; i < len(value); i++ {
		*(*byte)(unsafe.Pointer(uintptr(ptr + uint32(i)))) = value[i]
	}
	return ptr, uint32(len(value))
}

// Canonical ABI lowering for `handle(request) -> result<response, module-error>`.
//go:wasmexport handle
func handle(methodPtr, methodLen, pathPtr, pathLen, headersPtr, headersLen, bodyPtr, bodyLen int32) int32 {
	responseBody := cabiRealloc(0, 0, 1, uint32(methodLen+pathLen+1))
	copyFrom(uint32(methodPtr), uint32(methodLen), responseBody)
	*(*byte)(unsafe.Pointer(uintptr(responseBody + uint32(methodLen)))) = ' '
	copyFrom(uint32(pathPtr), uint32(pathLen), responseBody+uint32(methodLen)+1)

	namePtr, nameLen := allocateString("content-type")
	valuePtr, valueLen := allocateString("text/plain")
	headers := cabiRealloc(0, 0, 4, 16)
	writeU32(headers, namePtr)
	writeU32(headers+4, nameLen)
	writeU32(headers+8, valuePtr)
	writeU32(headers+12, valueLen)

	// result tag=0 (ok); response payload follows at offset 4.
	result := cabiRealloc(0, 0, 4, 24)
	writeU32(result, 0)
	writeU32(result+4, 200)
	writeU32(result+8, headers)
	writeU32(result+12, 1)
	writeU32(result+16, responseBody)
	writeU32(result+20, uint32(methodLen+pathLen+1))
	return int32(result)
}

func main() {}
