package main

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
)

// Gen derives every value from (seed, entity index, attribute id), so all
// candidates load the same logical dataset without it being held in memory,
// and the oracle can recompute any entity or any single attribute on demand.
type Gen struct {
	Seed uint64
	P    *Profile
}

// baseMillis anchors generated datetimes and row ids at 2026-01-01T00:00:00Z.
const baseMillis int64 = 1767225600000

func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (g Gen) h(i int, attr int16, salt uint64) uint64 {
	return mix(mix(g.Seed^uint64(i)*0x100000001b3) ^ uint64(attr)<<32 ^ salt)
}

// pick maps a hash to [0,n). With zipf set it squares a uniform variate, which
// concentrates about half the mass on the lowest quarter of the values.
func (g Gen) pick(h uint64, n int64) int64 {
	if n <= 1 {
		return 0
	}
	if !g.P.Zipf {
		return int64(h % uint64(n))
	}
	u := float64(h>>11) / float64(1<<53)
	return int64(u * u * float64(n))
}

// ID is the row id of entity i: UUIDv7-shaped, so ids rise with i the way
// Forma's generated ids rise with creation time.
func (g Gen) ID(i int) string {
	var b [16]byte
	ms := uint64(baseMillis) + uint64(i)
	b[0], b[1], b[2], b[3], b[4], b[5] = byte(ms>>40), byte(ms>>32), byte(ms>>24), byte(ms>>16), byte(ms>>8), byte(ms)
	binary.BigEndian.PutUint64(b[8:], g.h(i, 0, 1))
	binary.BigEndian.PutUint16(b[6:], uint16(g.h(i, 0, 2)))
	b[6] = b[6]&0x0f | 0x70
	b[8] = b[8]&0x3f | 0x80
	return formatUUID(b)
}

func formatUUID(b [16]byte) string {
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:]
}

func (g Gen) uuid(h uint64) string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], h)
	binary.BigEndian.PutUint64(b[8:], mix(h))
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return formatUUID(b)
}

var statuses = []string{"new", "open", "hold", "done", "dead"}

// scalar generates the value of a scalar attribute (or of one list element or
// object field when salt is non-zero).
func (g Gen) scalar(i int, a *AttrSpec, salt uint64) Val {
	h := g.h(i, a.ID, salt)
	switch a.Name {
	case "tenant":
		return Val{K: KText, S: fmt.Sprintf("t%03d", g.pick(h, a.Card))}
	case "status":
		return Val{K: KText, S: statuses[g.pick(h, a.Card)]}
	case "ext_key":
		return Val{K: KText, S: fmt.Sprintf("k%012d", i)}
	case "seq":
		return Val{K: KInt, I: int64(i)}
	}
	switch a.Kind {
	case KText:
		return Val{K: KText, S: fmt.Sprintf("%s-%06d", a.Name, g.pick(h, a.Card))}
	case KInt:
		card := a.Card
		if card == 0 {
			card = 1 << 40
		}
		return Val{K: KInt, I: g.pick(h, card)}
	case KNum:
		return Val{K: KNum, F: math.Round(float64(h%100000000)) / 100}
	case KBool:
		return Val{K: KBool, I: int64(h & 1)}
	case KTime:
		return Val{K: KTime, I: baseMillis + int64(h%(90*86400000))}
	default:
		return Val{K: KUUID, S: g.uuid(h)}
	}
}

// Present reports whether entity i carries attribute a.
func (g Gen) Present(i int, a *AttrSpec) bool {
	if a.Always {
		return true
	}
	return float64(g.h(i, a.ID, 99)%10000)/10000 < g.P.Density
}

// Attr generates attribute a of entity i. ok is false when it is absent.
func (g Gen) Attr(i int, a *AttrSpec) (AttrValue, bool) {
	if !g.Present(i, a) {
		return AttrValue{}, false
	}
	switch a.Shape {
	case List:
		n := int(g.h(i, a.ID, 7) % 4) // 0..3; zero is a present empty list
		v := AttrValue{Shape: List, List: []Val{}}
		for k := 0; k < n; k++ {
			v.List = append(v.List, g.scalar(i, a, uint64(100+k)))
		}
		return v, true
	case ObjList:
		n := int(g.h(i, a.ID, 7)%3) + 1 // 1..3 objects
		v := AttrValue{Shape: ObjList}
		for k := 0; k < n; k++ {
			o := make(map[string]Val, len(a.Fields))
			for f := range a.Fields {
				o[a.Fields[f].Name] = g.scalar(i, &a.Fields[f], uint64(100+k))
			}
			v.Objs = append(v.Objs, o)
		}
		return v, true
	default:
		return AttrValue{Shape: Scalar, Sc: g.scalar(i, a, 0)}, true
	}
}

// Entity generates the whole of entity i.
func (g Gen) Entity(i int) Entity {
	e := Entity{ID: g.ID(i), Attrs: make(map[string]AttrValue, len(g.P.Attrs))}
	for k := range g.P.Attrs {
		a := &g.P.Attrs[k]
		if v, ok := g.Attr(i, a); ok {
			e.Attrs[a.Name] = v
		}
	}
	return e
}
