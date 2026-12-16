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

## Recreating the local copies

From the repository root, download the drafts and extract UTF-8 `.txt` copies of both PDFs with the standalone
[Apache PDFBox 3.0.8 CLI](https://pdfbox.apache.org/3.0/download.html):

```sh
curl -L -o /tmp/sql20nn.zip http://web.archive.org/web/20230525220603/https://www.wiscorp.com/sql20nn.zip
unzip -o /tmp/sql20nn.zip '7IWD2-0[12]-*-2011-12.pdf' -d doc/sql-standard
curl -L -o doc/sql-standard/sql1992.txt https://www.contrib.andrew.cmu.edu/~shadow/sql/sql1992.txt
curl -L -o /tmp/pdfbox-app-3.0.8.jar \
  https://repo.maven.apache.org/maven2/org/apache/pdfbox/pdfbox-app/3.0.8/pdfbox-app-3.0.8.jar
for name in 7IWD2-01-Framework-2011-12 7IWD2-02-Foundation-2011-12; do
  java -jar /tmp/pdfbox-app-3.0.8.jar export:text -encoding UTF-8 \
    -i "doc/sql-standard/$name.pdf" -o "doc/sql-standard/$name.txt"
done
```

`export:text` is backed by PDFBox's `PDFTextStripper`; `-encoding UTF-8` is explicit so the output encoding does
not depend on the host platform.

## Useful sections (Foundation draft)

- 4.6 Datetimes and intervals
- 6.13 `<cast specification>`
- 6.31 `<datetime value expression>` (datetime ± interval rules)
- 6.33 `<interval value expression>`
- 9.5 Result of data type combinations (CASE, COALESCE, UNION)
- 24.1 SQLSTATE (Table 33, "SQLSTATE class and subclass values")

Example: `grep -n "<datetime value expression> ::=" doc/sql-standard/7IWD2-02-Foundation-2011-12.txt`
