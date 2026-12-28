package e2e

import (
	"fmt"

	"github.com/anishathalye/porcupine"
)

type kvInput struct {
	Key   string
	Op    string
	Value int
}

type kvOutput struct {
	Found bool
	Value int
}

// kvModel checks per-key linearizability. State is the key's current version
// (0 means the key does not exist yet).
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			in := op.Input.(kvInput)
			byKey[in.Key] = append(byKey[in.Key], op)
		}
		parts := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			parts = append(parts, ops)
		}
		return parts
	},
	Init: func() any {
		return 0
	},
	Step: func(state, input, output any) (bool, any) {
		cur := state.(int)
		in := input.(kvInput)
		out := output.(kvOutput)
		switch in.Op {
		case "put":
			return true, in.Value
		case "get":
			if cur == 0 {
				return !out.Found, cur
			}
			return out.Found && out.Value == cur, cur
		default:
			return false, cur
		}
	},
	DescribeOperation: func(input, output any) string {
		in := input.(kvInput)
		out := output.(kvOutput)
		if in.Op == "put" {
			return fmt.Sprintf("put(%s, %d)", in.Key, in.Value)
		}
		if !out.Found {
			return fmt.Sprintf("get(%s) -> 404", in.Key)
		}
		return fmt.Sprintf("get(%s) -> %d", in.Key, out.Value)
	},
}
