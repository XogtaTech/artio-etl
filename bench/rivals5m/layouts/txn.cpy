      * Card transaction record, 20 data fields and 2 fillers.
       01  TXN-RECORD.
           05  TXN-ID            PIC 9(10).
           05  ACCT-NO           PIC X(12).
           05  CUST-ID           PIC S9(9) COMP-3.
           05  TXN-DATE          PIC 9(8).
           05  POST-DATE         PIC 9(8).
           05  TXN-TYPE          PIC X(2).
           05  CHANNEL           PIC X(4).
           05  AMOUNT            PIC S9(9)V99 COMP-3.
           05  BALANCE           PIC S9(11)V99 COMP-3.
           05  FEE               PIC S9(5)V99.
           05  CURRENCY          PIC X(3).
           05  MERCHANT-NAME     PIC X(30).
           05  MERCHANT-CITY     PIC X(20).
           05  MCC               PIC 9(4).
           05  STATUS            PIC X(1).
           05  FILLER            PIC X(8).
           05  BRANCH-CODE       PIC 9(5).
           05  TELLER-ID         PIC X(6).
           05  RATE              PIC S9(3)V9(4) COMP-3.
           05  FILLER            PIC X(10).
           05  SEQ-NO            PIC 9(9) COMP.
