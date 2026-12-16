# SQL standard reference texts

Local reference copies of SQL standard drafts, used to check JParq behavior against the standard.
These are drafts, not the published ISO/IEC 9075 text. Numbering and wording may differ slightly
from the final standard. ISO/IEC holds the copyright.

| File | Content | Source |
|---|---|---|
| `7IWD2-02-Foundation-2011-12.pdf` / `.txt` | ISO/IEC 9075-2 (SQL/Foundation) informal working draft, 2011-12-21. This is SQL:2011 plus early SQL:2016 work. It holds syntax, data types, expressions, predicates, queries and SQLSTATE values. | `sql20nn.zip` from wiscorp.com, via the [Internet Archive](http://web.archive.org/web/20230525220603/https://www.wiscorp.com/sql20nn.zip) |
| `7IWD2-01-Framework-2011-12.pdf` / `.txt` | ISO/IEC 9075-1 (SQL/Framework), the same draft series: concepts and terminology. | Same archive |
| `sql1992.txt` | ISO/IEC 9075:1992 (SQL-92), second informal review draft, July 1992. | [CMU mirror](https://www.contrib.andrew.cmu.edu/~shadow/sql/sql1992.txt) |

The `.txt` files were extracted from the PDFs with Apache PDFBox so they can be searched with `grep`. The
PDFs remain authoritative for tables and layout.

## Useful sections (Foundation draft)

- 4.6 Datetimes and intervals
- 6.13 `<cast specification>`
- 6.31 `<datetime value expression>` (datetime ± interval rules)
- 6.33 `<interval value expression>`
- 9.5 Result of data type combinations (CASE, COALESCE, UNION)
- 24.1 SQLSTATE (Table 33, "SQLSTATE class and subclass values")

Example: `grep -n "<datetime value expression> ::=" doc/sql-standard/7IWD2-02-Foundation-2011-12.txt`
