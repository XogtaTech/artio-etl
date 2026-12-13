# Third-party notices

Code in this repository that is ported from another project, with the notice
and license text that project's license requires. The summary is in `NOTICE`.

## Apache Spark

Several functions are Go ports of Apache Spark code, so that this engine
answers what Spark answers to the last bit. Each file names its source in a
header comment; `NOTICE` lists them. Apache Spark is distributed under the
Apache License 2.0.

Copyright 2014 and onwards The Apache Software Foundation

This product includes software developed at The Apache Software Foundation
(https://www.apache.org/).

Source and license: https://github.com/apache/spark

## ReproBLAS

`internal/aggregate/binned.go` is a Go port of ReproBLAS v2.1.0's
double-precision binned routines (`dmdupdate`, `dmddeposit`, `dmrenorm`,
`dmdmadd`, `ddmconv`), with the fold fixed at three. ReproBLAS is distributed
under the following license, reproduced as its conditions require.

Source: https://github.com/willow-ahrens/ReproBLAS

```
Software Development License

Copyright © 2016, University of California All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

* Redistributions of source code must retain the above copyright notice, this list
of conditions and the disclaimer below;

* Redistributions in binary form must reproduce the above copyright notice, this
list of conditions and the disclaimer below in the documentation and/or other
materials provided with the distribution.

* Neither the name of the University of California nor the names of its
contributors may be used to endorse or promote products derived from this
software without specific prior written permission.

DISCLAIMER

THIS SOFTWARE IS PROVIDED BY UNIVERSITY OF CALIFORNIA AS IS AND ANY EXPRESS OR
IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF
MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT
SHALL UNIVERSITY OF CALIFORNIA BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO,
PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR
BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING
IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
OF SUCH DAMAGE.
```

## Dependencies

Go modules this repository depends on are listed in `go.mod` and distributed
under their own licenses; none is vendored here. Forked dependencies are
described in the README.
