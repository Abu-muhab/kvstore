package kvstore

import "strconv"

// [BloomFilter] is a probabilistic set that tells if an entry might be present or absolutely absent from it.
// can return false positives but never false negatives.
type BloomFilter struct {
	// holds the bits array in byte buckets
	bytes []byte

	// number of hashes to represent an input
	hashCount uint

	// number of bits in the filter
	size uint
}

// Factory for creating a [BloomFilter]
func NewBloomFilter(size uint, hashCount uint) *BloomFilter {
	bloomFilter := BloomFilter{}

	bloomFilter.bytes = make([]byte, (size+7)/8)
	bloomFilter.size = size
	bloomFilter.hashCount = hashCount

	return &bloomFilter
}

// Creates [BloomFilter.hashCount]'s amount of int hashes for a given value
func (bloomFilter *BloomFilter) HashBloomEntry(value string) []int {
	hashes := make([]int, 0)
	for i := range bloomFilter.hashCount {
		hash := 0
		v := strconv.Itoa(int(i)) + ":" + value
		chars := []byte(v)

		for _, char := range chars {
			hash = (hash*31 + int(char)) & 0x7FFFFFFF
		}

		hashes = append(hashes, hash)
	}

	return hashes
}

// Converts int hashes to positions ranging from 0 to ([BloomFilter.size]-1)
func (bloomFilter *BloomFilter) GetHashPositions(hashes []int) []uint {
	var positions []uint
	for _, hash := range hashes {
		positions = append(positions, uint(hash%int(bloomFilter.size)))
	}
	return positions
}

// Maps a position to a byte bucket, and a bit position within the byte bucket
func (bloomFilter *BloomFilter) ByteBitIndex(position uint) (byteIndex uint, bitIndex uint) {
	_byteIndex := position / 8
	_bitIndex := position % 8
	return _byteIndex, _bitIndex
}

// Adds a value to the [BloomFilter]
func (bloomFilter *BloomFilter) Add(value string) {
	hashes := bloomFilter.HashBloomEntry(value)
	positions := bloomFilter.GetHashPositions(hashes)

	for _, position := range positions {
		byteIndex, bitIndex := bloomFilter.ByteBitIndex(position)
		bloomFilter.bytes[byteIndex] = bloomFilter.bytes[byteIndex] | 1<<bitIndex
	}
}

// Tells us is a value is definately absent or probably present in the [BloomFilter]'s set
func (bloomFilter *BloomFilter) MightContain(value string) bool {
	hashes := bloomFilter.HashBloomEntry(value)
	positions := bloomFilter.GetHashPositions(hashes)

	for _, position := range positions {
		byteIndex, bitIndex := bloomFilter.ByteBitIndex(position)

		doesNotContain := (bloomFilter.bytes[byteIndex] & (1 << bitIndex)) == 0
		if doesNotContain {
			return false
		}
	}

	return true
}
