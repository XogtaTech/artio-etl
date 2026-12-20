package frame

// AppendListFixed appends one non-null list cell whose elements are already
// packed, for a list column of a fixed-width element kind (int, float, bool,
// date, timestamp, decimal). It is AppendList without a Value per element,
// which is what a collector emitting a million small lists cannot afford.
func (c *Column) AppendListFixed(vals []int64) {
	c.markNull(c.n)
	c.nulls[c.n>>6] &^= 1 << uint(c.n&63)
	c.child.AppendFixed(vals, nil)
	c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	c.n++
}

// AppendListText is AppendListFixed for a list of strings.
func (c *Column) AppendListText(vals []string) {
	c.markNull(c.n)
	c.nulls[c.n>>6] &^= 1 << uint(c.n&63)
	c.child.AppendText(vals, nil)
	c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	c.n++
}
