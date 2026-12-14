// Derived from unchanged original Go calls and successful native assertions.
const ACROSS_COLUMNS: &[Step] = &[
    Step::Row { schema: "test", table: "table_5", timestamp: 100, columns: &["data", "id"], expected: &["data", "id"], identity: "0xc0581c1500" },
    Step::Ddl { schema: "test", table: "table_5", timestamp: 200 },
    Step::Row { schema: "test", table: "table_5", timestamp: 300, columns: &["data", "id", "new_col"], expected: &["data", "id", "new_col"], identity: "0xc0581c1600" },
    Step::Row { schema: "test", table: "table_5", timestamp: 100, columns: &["data", "id"], expected: &["data", "id"], identity: "0xc0581c1500" },
];
const SAME_COMMIT_BOUNDARY: &[Step] = &[
    Step::Ddl { schema: "test", table: "table_5", timestamp: 200 },
    Step::Row { schema: "test", table: "table_5", timestamp: 200, columns: &["data", "id", "new_col"], expected: &["data", "id", "new_col"], identity: "0xc0581c1700" },
    Step::Row { schema: "test", table: "table_5", timestamp: 300, columns: &["data", "id"], expected: &["data", "id"], identity: "0xc0581c1800" },
    Step::Row { schema: "test", table: "table_5", timestamp: 200, columns: &["data", "id", "new_col"], expected: &["data", "id", "new_col"], identity: "0xc0581c1700" },
];
