package execute

// CodedError tags a quality-gate error with the code its caller reports,
// because one gate can fail three different ways and each has its own name.
type CodedError struct {
	Code string
	Err  error
}

func (e *CodedError) Error() string { return e.Err.Error() }
func (e *CodedError) Unwrap() error { return e.Err }
