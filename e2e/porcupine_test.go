package e2e

import (
	"testing"

	"github.com/anishathalye/porcupine"
)

func TestPorcupineModelValidHistory(t *testing.T) {
	ops := []porcupine.Operation{
		{ClientId: 0, Input: kvInput{Key: "k1", Op: "put", Value: 1}, Output: kvOutput{}, Call: 0, Return: 10},
		{ClientId: 1, Input: kvInput{Key: "k1", Op: "get"}, Output: kvOutput{Found: true, Value: 1}, Call: 15, Return: 20},
		{ClientId: 2, Input: kvInput{Key: "k2", Op: "get"}, Output: kvOutput{Found: false}, Call: 5, Return: 12},
	}
	res, _ := porcupine.CheckOperationsVerbose(kvModel, ops, 0)
	if res != porcupine.Ok {
		t.Fatalf("expected valid history, got %v", res)
	}
}

func TestPorcupineModelDetectsStaleRead(t *testing.T) {
	ops := []porcupine.Operation{
		{ClientId: 0, Input: kvInput{Key: "k1", Op: "put", Value: 1}, Output: kvOutput{}, Call: 0, Return: 10},
		{ClientId: 1, Input: kvInput{Key: "k1", Op: "put", Value: 2}, Output: kvOutput{}, Call: 12, Return: 20},
		{ClientId: 2, Input: kvInput{Key: "k1", Op: "get"}, Output: kvOutput{Found: true, Value: 1}, Call: 25, Return: 30},
	}
	res, _ := porcupine.CheckOperationsVerbose(kvModel, ops, 0)
	if res != porcupine.Illegal {
		t.Fatalf("expected illegal history (stale read), got %v", res)
	}
}
