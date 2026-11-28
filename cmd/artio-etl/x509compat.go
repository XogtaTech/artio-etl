// SQL Server writes itself a self-signed certificate at every start when none
// is configured, with a random serial that is negative about half the time.
// Go 1.23 refuses to parse such a certificate, so a connection fails or works
// depending on how the server last restarted, TrustServerCertificate or not.
// Accept negative serials, as Go did before.
//go:debug x509negativeserial=1

package main
