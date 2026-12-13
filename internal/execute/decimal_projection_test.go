package execute

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Projecting a decimal column.
//
// This is where the scale was dropped first: the projection rebuilt each
// output field from a Kind, so every decimal downstream was a scale-zero
// column rendering its unscaled integer — a total of 1000.00 reading as
// 100000. Nothing in the runner's tests projected a decimal, so the bug had
// nowhere to show itself.
func TestAProjectedDecimalKeepsItsType(t *testing.T) {
	fields, err := ProjectedFields([]contract.Column{
		{Name: "region", Type: "string", Keep: true},
		{Name: "amount", Type: "decimal(11,2)", Keep: true},
	})
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("fields = %d", len(fields))
	}
	amount := fields[1]
	if amount.Kind != frame.KindDecimal || amount.Precision() != 11 || amount.Scale() != 2 {
		t.Fatalf("amount = %v(%d,%d), want decimal(11,2)",
			amount.Kind, amount.Precision(), amount.Scale())
	}

	// And the field is usable: building a column from it is what would panic
	// if the projection had produced a decimal without its type.
	col := frame.NewColumnFor(amount, 1)
	col.Append(frame.Decimal(100000, 2))
	if got := col.At(0).String(); got != "1000.00" {
		t.Fatalf("value = %s, want 1000.00", got)
	}
}
