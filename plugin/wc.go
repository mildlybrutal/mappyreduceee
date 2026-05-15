package main

import (
	"strconv"
	"strings"
	"unicode"

	"github.com/mildlybrutal/mapreduce-impl/mr"
)

func Map(filename string, contents string) []mr.KeyValue {
	// split on anything that isn't a letter
	// unicode.IsLetter handles accented chars, not just a-z
	words := strings.FieldsFunc(contents, func(r rune) bool {
		return !unicode.IsLetter(r)
	})

	var kvs []mr.KeyValue
	for _, word := range words {
		kvs = append(kvs, mr.KeyValue{
			Key:   strings.ToLower(word),
			Value: "1",
		})
	}
	return kvs
}

func Reduce(key string, values []string) string {
	// values is ["1","1","1",...] — just count the length
	return strconv.Itoa(len(values))
}
