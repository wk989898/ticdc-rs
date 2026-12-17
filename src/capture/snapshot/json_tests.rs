use super::*;
use serde_json::json;

#[tokio::test]
#[ignore = "requires SQL_PREDICATE_TEST_SOCKET pointing to an isolated MySQL or TiDB"]
async fn snapshot_json_types_follow_each_row_across_page_boundaries() -> Result<()> {
    let options = sqlx::mysql::MySqlConnectOptions::new()
        .username("root")
        .socket(std::env::var("SQL_PREDICATE_TEST_SOCKET")?);
    let mut up = MySqlConnection::connect_with(&options).await?;
    let db = format!("snapshot_json_{}", uuid::Uuid::new_v4().simple());
    let table = Table::from_value(
        &json!({"id":120,"pk_is_handle":true,"cols":[
            {"id":1,"state":5,"name":{"O":"id","L":"id"},"type":{"Tp":3,"Flag":3}},
            {"id":2,"state":5,"name":{"O":"doc","L":"doc"},"type":{"Tp":245,"Flag":0}}
        ]}),
        &db,
        "docs",
    )?;
    up.execute(format!("CREATE DATABASE {db}").as_str()).await?;
    let result = async {
        up.execute(format!("CREATE TABLE {db}.docs(id INT PRIMARY KEY,doc JSON)").as_str())
            .await?;
        let data = (1..=256)
            .rev()
            .map(|i| {
                let n = if i % 2 == 0 { "1e0" } else { "1" };
                format!("({i}, JSON_OBJECT('n',{n},'s','item{i}'))")
            })
            .collect::<Vec<_>>()
            .join(",");
        up.execute(
            format!("INSERT INTO {db}.docs VALUES {data},(257,NULL),(258,'[]'),(259,'[1]')")
                .as_str(),
        )
        .await?;
        let page = capture_batch(&mut up, &table, None, Position::Key(None), 256, 1 << 20).await?;
        ensure!(page.rows.len() == 256, "short snapshot");
        for (j, (values, fields)) in page.rows.iter().enumerate() {
            let i = j + 1;
            let doc: serde_json::Value = serde_json::from_str(fields[1].as_str().unwrap())?;
            ensure!(
                doc["s"] == format!("item{i}") && doc["n"].is_f64() == (i % 2 == 0),
                "row {i}: {doc}"
            );
            ensure!(
                values[1].contains("1e0") == (i % 2 == 0),
                "unexpected JSON literal {}",
                values[1]
            );
        }
        let tail = capture_batch(
            &mut up,
            &table,
            None,
            Position::Key(page.next.as_deref()),
            10,
            1 << 20,
        )
        .await?;
        ensure!(
            tail.rows.len() == 3
                && tail.rows[0].1[1].is_null()
                && tail.rows[1].1[1] == "[]"
                && tail.rows[2].1[1] == "[1]",
            "wrong JSON tail"
        );
        let offset =
            capture_batch(&mut up, &table, None, Position::Offset(255), 4, 1 << 20).await?;
        ensure!(
            offset.rows[0] == page.rows[255] && offset.rows[1..] == tail.rows,
            "offset scan mismatch"
        );
        // Interleaved path sets must not exchange type information. A wide
        // document also needs multiple projections for one row.
        let wide = serde_json::to_string(&vec![1; 257])?;
        up.execute(format!("INSERT INTO {db}.docs VALUES (260,'{wide}'),(261,'[1.5]')").as_str())
            .await?;
        let mixed = capture_batch(
            &mut up,
            &table,
            None,
            Position::Key(Some("258")),
            3,
            1 << 20,
        )
        .await?;
        ensure!(
            mixed.rows.len() == 3
                && mixed.rows[0].1[1] == "[1]"
                && mixed.rows[1].1[1] == wide
                && mixed.rows[2].1[1] == "[1.5]",
            "mixed JSON types"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    up.execute(format!("DROP DATABASE {db}").as_str()).await?;
    result
}
