# Pinned TiDB collation keys for CSV ENUM/SET

These tables were exported through `collate.GetCollator(name).KeyWithoutTrimRightSpace`
from TiDB `dc0024f088cb` (the dependency pinned by the original TiCDC reference).
They are used with the storage consumer's default `newCollationEnabled=true`.
`metadata.json` records the file hashes, per-rune outcome stream hashes, point
limits and native exceptions from the pinned export.

`general.bin`, `gbk_chinese.bin` and `gbk_bin.bin` contain 65536 little-endian u16
keys. General CI always emits two big-endian bytes; the GBK collators emit one
byte for keys <=255 and two big-endian bytes otherwise. General CI maps
non-BMP characters to FFFD. Both GBK tables use `?` for non-BMP characters.

The UCA files start with `TCOLLP01`, followed by little-endian u32 point limit
and page count. The directory has one u32 per 256-code-point page. FFFFFFFF
means every key in that page equals the UCA implicit key: the big-endian u16
pair `((r >> 15) + FBC0, (r & 7FFF) | 8000)`. Other directory values are absolute
offsets to 257 little-endian u32 offsets followed by the page's key bytes.
Offsets index that local key blob. Empty keys represent ignorable characters;
the recorded panic point must be checked separately before table lookup.

The 0400 table covers the BMP and maps other Unicode scalars to FFFD. The 0900
table covers all Unicode code points. Exporting all 1376256 rune outcomes found
one native table-index panic at U+2CEA1 in 0900. The Rust API returns an error
when that native path is reached. The native pinyin collator is also
unimplemented; it returns an error when used, while empty SET still returns 0.

Trailing ASCII spaces are removed once per complete string for padded
collations. `binary`, `utf8mb4_0900_bin` and UCA 0900 preserve them. Aliases,
unsupported-name fallback, invalid UTF-8 Compare versus Key behavior, schema
order and SET key deduplication are implemented in the Rust modules.

The independent native audit reconstructs every key from the binary format and
matches its native outcome stream hash. It also retains the first failed export
and confirms the first four table files are identical. Rust tests replay 12070
original-converter observations and 38794 byte-oriented collator/ENUM/SET
observations, including invalid UTF-8 and both native panic paths.
