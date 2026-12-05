package capture

import (
	"context"
	"reflect"
	"testing"

	"golang.org/x/net/bpf"
)

func TestParseDecimalBPF(t *testing.T) {
	got, err := parseDecimalBPF("4\n40 0 0 12\n21 0 1 2048\n6 0 0 256\n6 0 0 0\n")
	if err != nil {
		t.Fatal(err)
	}
	want := []bpf.RawInstruction{
		{Op: 40, K: 12},
		{Op: 21, Jf: 1, K: 2048},
		{Op: 6, K: 256},
		{Op: 6},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("instructions = %#v, want %#v", got, want)
	}
}

func TestParseDecimalBPFRejectsCountMismatch(t *testing.T) {
	if _, err := parseDecimalBPF("2\n6 0 0 256\n"); err == nil {
		t.Fatal("instruction count mismatch unexpectedly accepted")
	}
}

func TestEmptyFilterCompilesToSnaplenReturn(t *testing.T) {
	compiler := NewDumpcapFilterCompiler("binary-that-must-not-run")
	got, err := compiler.Compile(context.Background(), "eth0", "", 512)
	if err != nil {
		t.Fatal(err)
	}
	want := []bpf.RawInstruction{{Op: 0x06, K: 512}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("instructions = %#v, want %#v", got, want)
	}
}

func TestParseAssemblyBPFMatchesTcpdumpBytecode(t *testing.T) {
	cases := []struct {
		name     string
		assembly string
		decimal  string
	}{
		{
			name: "workload ingress UDP filter",
			assembly: `(000) ldh      [12]
(001) jeq      #0x800           jt 2	jf 12
(002) ld       [30]
(003) jeq      #0xac10d4fe      jt 4	jf 12
(004) ldb      [23]
(005) jeq      #0x11            jt 6	jf 12
(006) ldh      [20]
(007) jset     #0x1fff          jt 12	jf 8
(008) ldxb     4*([14]&0xf)
(009) ldh      [x + 16]
(010) jeq      #0x2328          jt 11	jf 12
(011) ret      #65535
(012) ret      #0
`,
			decimal: `13
40 0 0 12
21 0 10 2048
32 0 0 30
21 0 8 2886784254
48 0 0 23
21 0 6 17
40 0 0 20
69 4 0 8191
177 0 0 14
72 0 0 16
21 0 1 9000
6 0 0 65535
6 0 0 0
`,
		},
		{
			name: "vlan with Linux aux offset ALU and scratch memory",
			assembly: `(000) ld       #0x0
(001) st       M[0]
(002) st       M[1]
(003) ldb      [vlanp]
(004) jeq      #0x1             jt 12	jf 5
(005) ld       #0x4
(006) st       M[0]
(007) st       M[1]
(008) ldh      [12]
(009) jeq      #0x8100          jt 12	jf 10
(010) jeq      #0x88a8          jt 12	jf 11
(011) jeq      #0x9100          jt 12	jf 19
(012) ldx      M[1]
(013) ldb      [x + 14]
(014) and      #0xf
(015) lsh      #2
(016) add      x
(017) tax      
(018) ret      #65535
(019) ret      #0
`,
			decimal: `20
0 0 0 0
2 0 0 0
2 0 0 1
48 0 0 4294963248
21 7 0 1
0 0 0 4
2 0 0 0
2 0 0 1
40 0 0 12
21 2 0 33024
21 1 0 34984
21 0 7 37120
97 0 0 1
80 0 0 14
84 0 0 15
100 0 0 2
12 0 0 0
7 0 0 0
6 0 0 65535
6 0 0 0
`,
		},
		{
			name: "pktlen jgt jge ja stx neg txa ret a",
			assembly: `(000) ld       #pktlen
(001) jgt      #0x80            jt 7	jf 2
(002) ldx      #0x10
(003) stx      M[2]
(004) neg
(005) txa
(006) ja       8
(007) ret      a
(008) ret      #0
`,
			decimal: `9
128 0 0 0
37 5 0 128
1 0 0 16
3 0 0 2
132 0 0 0
135 0 0 0
5 0 0 1
22 0 0 0
6 0 0 0
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseBPF(tc.assembly)
			if err != nil {
				t.Fatalf("parseBPF(assembly): %v", err)
			}
			want, err := parseBPF(tc.decimal)
			if err != nil {
				t.Fatalf("parseBPF(decimal): %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("assembly bytecode mismatch:\ngot:  %#v\nwant: %#v", got, want)
			}
		})
	}
}

func TestParseAssemblyBPFRejectsMalformedInput(t *testing.T) {
	invalid := []string{
		"(001) ret #0\n",
		"(000) jeq #0x800 jt 0 jf 1\n(001) ret #0\n",
		"(000) jeq #0x800 jt 1 jf 2\n(001) ret #0\n",
		"(000) st M[16]\n",
		"(000) unknown #1\n",
	}
	for _, sample := range invalid {
		if _, err := parseBPF(sample); err == nil {
			t.Fatalf("invalid BPF assembly unexpectedly accepted: %q", sample)
		}
	}
}
