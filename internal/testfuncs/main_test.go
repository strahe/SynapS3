package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestRangesFollowSyntaxAndTestNames(t *testing.T) {
	source := "package example\n" +
		"\n" +
		"import \"testing\"\n" +
		"\n" +
		"func TestRawString(t *testing.T) {\n" +
		"\tconst text = `\n" +
		"}\n" +
		"`\n" +
		"\t_ = text\n" +
		"}\n" +
		"\n" +
		"func TestOneLine(t *testing.T) { t.Helper() }\n" +
		"\n" +
		"func Testlower(t *testing.T) {}\n" +
		"\n" +
		"func TestHelper(tb testing.TB) {}\n" +
		"\n" +
		"type suite struct{}\n" +
		"\n" +
		"func (suite) TestMethod(t *testing.T) {}\n" +
		"\n" +
		"func Test(t *testing.T) {\n" +
		"}\n"
	path := filepath.Join(t.TempDir(), "example_test.go")
	if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	ranges, err := testRanges([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	want := []testFunc{
		{Name: "TestRawString", First: 5, Last: 10},
		{Name: "TestOneLine", First: 12, Last: 12},
		{Name: "Test", First: 22, Last: 23},
	}
	if got := ranges[path]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ranges = %+v, want %+v", got, want)
	}
}
