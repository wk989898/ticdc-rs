//! Resolve an interrupted named RECOVER using the downstream DROP job.
use super::{table_replay, Ddl, Job};
use anyhow::{ensure, Result};
use sqlx::MySqlConnection;

fn named(query: &str, db: &str, table: &str) -> bool {
    use sqlparser::{
        dialect::MySqlDialect,
        tokenizer::{Token, Tokenizer, Whitespace},
    };
    let Ok(mut tokens) = Tokenizer::new(&MySqlDialect {}, query).tokenize() else {
        return false;
    };
    tokens.retain(|t| {
        !matches!(
            t,
            Token::Whitespace(Whitespace::Space | Whitespace::Tab | Whitespace::Newline)
        )
    });
    if tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    let [Token::Word(verb), Token::Word(kind), Token::Word(schema), Token::Period, Token::Word(name)] =
        tokens.as_slice()
    else {
        return false;
    };
    verb.quote_style.is_none()
        && verb.value.eq_ignore_ascii_case("RECOVER")
        && kind.quote_style.is_none()
        && kind.value.eq_ignore_ascii_case("TABLE")
        && matches!(schema.quote_style, None | Some('`'))
        && matches!(name.quote_style, None | Some('`'))
        && schema.value == db
        && name.value == table
}

pub(super) fn is_named(job: &Job) -> bool {
    job.query
        .trim_start()
        .get(..7)
        .is_some_and(|start| start.eq_ignore_ascii_case("RECOVER"))
        && named(&job.query, &job.db, &job.table)
}

pub(super) fn plain(ddl: &Ddl) -> bool {
    ddl.job["type"] == 25
        && ddl.table.id > 0
        && ddl.job["table_id"] == ddl.table.id
        && named(&ddl.query, ddl.table.target_db(), ddl.table.target_name())
}

// The feed retains its original SQL and hash. Only the submitted statement
// changes after a fenced recovery has persisted the dropped table's ID.
pub(super) fn pinned_query(job: &Job) -> Option<String> {
    if job.target_table_id.is_some() && is_named(job) {
        Some(format!("RECOVER TABLE BY JOB {}", job.floor))
    } else {
        None
    }
}

pub(super) async fn dropped_table(
    down: &mut MySqlConnection,
    feed: &str,
    job: &Job,
) -> Result<u64> {
    // The recorded floor predates the interrupted command. Require that
    // exact job to be this feed's successful DROP of the intended name.
    // A newer same-name job could denote an entirely different table.
    let rows: Vec<(u64, u64, String, String, String)> = sqlx::query_as(
        "SELECT CAST(JOB_ID AS UNSIGNED),CAST(TABLE_ID AS UNSIGNED),CAST(JOB_TYPE AS CHAR),\
         CAST(STATE AS CHAR),CAST(QUERY AS CHAR) FROM information_schema.ddl_jobs \
         WHERE JOB_ID>=? AND DB_NAME=? AND TABLE_NAME=? LIMIT 2",
    )
    .bind(job.floor)
    .bind(&job.db)
    .bind(&job.table)
    .fetch_all(&mut *down)
    .await?;
    let drop = format!(
        "DROP TABLE {}.{}",
        crate::codec::quote(&job.db),
        crate::codec::quote(&job.table)
    );
    let tagged = crate::worker::ddl_sql(feed, &drop);
    let [(id, table_id, kind, state, query)] = rows.as_slice() else {
        anyhow::bail!("cannot identify a unique downstream DROP for RECOVER");
    };
    ensure!(
        *id == job.floor
            && *table_id > 0
            && kind == "drop table"
            && state == "synced"
            && *query == tagged
            && tagged != drop,
        "downstream DROP does not match the RECOVER intent"
    );
    ensure!(
        job.target_table_id
            .is_none_or(|expected| expected == *table_id),
        "downstream DROP identity changed during RECOVER"
    );
    ensure!(
        crate::ddl::table_engine(down, &job.db, &job.table)
            .await?
            .is_none(),
        "RECOVER target already exists"
    );
    Ok(*table_id)
}

pub(super) async fn validate_target(down: &mut MySqlConnection, job: &Job) -> Result<()> {
    if pinned_query(job).is_some() {
        ensure!(
            table_replay::target(down, &job.db, &job.table).await? == job.target_table_id,
            "recovered downstream table has a different physical ID"
        );
    }
    Ok(())
}
