use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use rdl_common::{CatalogKind, Config, redact_secrets};
use rdl_sql::{
    OutputFormat, SessionContext,
    arrow::{
        array::{BooleanArray, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    sqlparser::{
        dialect::GenericDialect,
        tokenizer::{Token, Tokenizer},
    },
};
use rustyline::{
    Completer, Editor, Helper, Highlighter, Hinter,
    error::ReadlineError,
    history::DefaultHistory,
    validate::{ValidationContext, ValidationResult, Validator},
};

#[derive(Args)]
pub(crate) struct SqlArgs {
    #[arg(short = 'e', value_name = "QUERY")]
    query: Option<String>,
    /// Output format for query results.
    #[arg(long, value_enum, default_value_t = Format::Table)]
    format: Format,
    /// Print planning and execution times to stderr.
    #[arg(long)]
    timing: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Table,
    Csv,
    Json,
}

impl From<Format> for OutputFormat {
    fn from(value: Format) -> Self {
        match value {
            Format::Table => Self::Table,
            Format::Csv => Self::Csv,
            Format::Json => Self::Json,
        }
    }
}

#[tokio::main(flavor = "multi_thread")]
pub(crate) async fn run(root: &Path, args: SqlArgs) -> Result<()> {
    let config = Config::from_project(root).context("read lakehouse configuration")?;
    let secrets = config.secret_values();
    let connect_context = match config.catalog_kind() {
        CatalogKind::Local => "connect to the Lakekeeper warehouse",
        CatalogKind::Rest => "connect to the Iceberg REST catalog",
    };
    let ctx = rdl_sql::connect(&config)
        .await
        .map_err(|error| anyhow::anyhow!("{}", redact_secrets(&error.to_string(), &secrets)))
        .context(connect_context)?;
    let result = if let Some(query) = args.query {
        query_and_print(&ctx, &query, args.format, args.timing).await
    } else {
        repl(&ctx, args.format, args.timing).await
    };
    result.map_err(|error| anyhow::anyhow!("{}", redact_secrets(&format!("{error:#}"), &secrets)))
}

async fn query_and_print(
    ctx: &SessionContext,
    sql: &str,
    format: Format,
    timing: bool,
) -> Result<()> {
    let result = rdl_sql::run_query(ctx, sql).await?;
    rdl_sql::write_results(&result.batches, format.into(), io::stdout().lock())?;
    if timing {
        eprintln!(
            "Planning: {:.3} ms; execution: {:.3} ms",
            result.plan_ms, result.exec_ms
        );
    }
    Ok(())
}

#[derive(Debug, Eq, PartialEq)]
enum Input<'a> {
    Sql(&'a str),
    List,
    Describe(&'a str),
    Quit,
}

fn parse_input(input: &str) -> Result<Input<'_>> {
    let input = input.trim();
    if !input.starts_with('\\') {
        return Ok(Input::Sql(input));
    }
    let (command, argument) = input.split_once(char::is_whitespace).unwrap_or((input, ""));
    match (command, argument.trim()) {
        ("\\d", "") => Ok(Input::List),
        ("\\d", table) => Ok(Input::Describe(table)),
        ("\\q", "") => Ok(Input::Quit),
        _ => bail!("unknown meta command: use \\d, \\d <table>, or \\q"),
    }
}

fn is_complete(input: &str) -> bool {
    if input.trim().is_empty() || input.trim_start().starts_with('\\') {
        return true;
    }
    Tokenizer::new(&GenericDialect {}, input)
        .tokenize()
        .is_ok_and(|tokens| {
            tokens
                .iter()
                .rfind(|token| !matches!(token, Token::Whitespace(_)))
                == Some(&Token::SemiColon)
        })
}

#[derive(Completer, Helper, Highlighter, Hinter)]
struct SqlInput;

impl Validator for SqlInput {
    fn validate(&self, context: &mut ValidationContext<'_>) -> rustyline::Result<ValidationResult> {
        Ok(if is_complete(context.input()) {
            ValidationResult::Valid(None)
        } else {
            ValidationResult::Incomplete
        })
    }
}

fn history_path() -> Result<PathBuf> {
    let path = dirs::data_local_dir()
        .context("cannot locate the user data directory")?
        .join("rustdatalake");
    fs::create_dir_all(&path).context("create the SQL history directory")?;
    Ok(path.join("sql.history"))
}

async fn repl(ctx: &SessionContext, format: Format, timing: bool) -> Result<()> {
    let history = history_path()?;
    let mut editor = Editor::<SqlInput, DefaultHistory>::new()?;
    editor.set_helper(Some(SqlInput));
    if history.try_exists()? {
        editor.load_history(&history).context("load SQL history")?;
    }
    let result: Result<()> = loop {
        let line = match editor.readline("rdl> ") {
            Ok(line) => line,
            Err(ReadlineError::Eof) => break Ok(()),
            Err(ReadlineError::Interrupted) => continue,
            Err(error) => break Err(error.into()),
        };
        if line.trim().is_empty() {
            continue;
        }
        editor.add_history_entry(&line)?;
        let result = match parse_input(&line) {
            Ok(Input::Quit) => break Ok(()),
            Ok(Input::List) => query_and_print(ctx, "SHOW TABLES", format, timing).await,
            Ok(Input::Describe(name)) => describe(ctx, name, format).await,
            Ok(Input::Sql(sql)) => query_and_print(ctx, sql, format, timing).await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            eprintln!("error: {error:#}");
        }
    };
    let save = editor.save_history(&history).context("save SQL history");
    result?;
    save
}

async fn describe(ctx: &SessionContext, table: &str, format: Format) -> Result<()> {
    let table = ctx.table(table).await?;
    let schema = table.schema();
    let names = StringArray::from_iter_values(schema.fields().iter().map(|field| field.name()));
    let types = StringArray::from_iter_values(
        schema
            .fields()
            .iter()
            .map(|field| field.data_type().to_string()),
    );
    let nullable = BooleanArray::from_iter(
        schema
            .fields()
            .iter()
            .map(|field| Some(field.is_nullable())),
    );
    let columns = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("column_name", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, false),
            Field::new("nullable", DataType::Boolean, false),
        ])),
        vec![Arc::new(names), Arc::new(types), Arc::new(nullable)],
    )?;
    rdl_sql::write_results(&[columns], format.into(), io::stdout().lock())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_meta_commands() -> Result<()> {
        assert_eq!(parse_input(" \\d ")?, Input::List);
        assert_eq!(
            parse_input("\\d demo.\"order lines\"")?,
            Input::Describe("demo.\"order lines\"")
        );
        assert_eq!(parse_input("\\q")?, Input::Quit);
        assert_eq!(parse_input("select 1;")?, Input::Sql("select 1;"));
        assert!(parse_input("\\unknown").is_err());
        assert!(parse_input("\\q extra").is_err());
        Ok(())
    }

    #[test]
    fn multi_line_sql_waits_for_a_real_terminator() {
        assert!(is_complete("\\d t"));
        assert!(is_complete("select\n1; -- done"));
        assert!(!is_complete("select ';' -- no terminator"));
        assert!(!is_complete("select 'unfinished;"));
        assert!(!is_complete("select\n1"));
    }
}
