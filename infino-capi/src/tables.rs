//! The names a statement reads relations by, for the plugin to send the
//! statement through the connection of the database its tables live in
//! ([`infino_sql_tables`](crate::infino_sql_tables)). Each database is a
//! catalog of its own on a connection of its own, and the engine resolves a
//! statement's tables in the catalog of the connection that runs it, so the
//! plugin picks the connection before the statement reaches the engine.

use std::ops::ControlFlow;

use datafusion::sql::parser::{DFParser, Statement as DFStatement};
use datafusion::sql::sqlparser::ast::{ObjectNamePart, Select, TableFactor, Visit, Visitor};

use crate::read_sql::{folded, string_arg};

/// The table functions that name a table at more than their first
/// argument: a graph walk names its edges, its table and its seeds.
const WALKS: [&str; 2] = ["graph_walk", "graph_rank"];
/// Where a walk names its tables.
const WALK_TABLES: [usize; 3] = [0, 1, 2];
/// Where any other table function names its table: the engine's searches
/// and the plugin's own search placeholder name it first.
const FIRST: [usize; 1] = [0];

/// Every name `sql` reads a relation by, each once, in the order it names
/// them, at any depth (subqueries in expressions included): each table it
/// names, as the engine folds the name's last part, and the string each
/// table function names its table by. Some may be no table at all (a
/// `WITH` name, a generator's first argument): the plugin keeps only the
/// names it knows as tables. A statement that does not parse is an error.
pub(crate) fn tables(sql: &str) -> Result<Vec<String>, String> {
    let statements = DFParser::parse_sql(sql).map_err(|e| e.to_string())?;
    let mut names = Names::default();
    for statement in &statements {
        let DFStatement::Statement(statement) = statement else {
            return Err("only a SQL statement names the tables it reads".to_string());
        };
        let _ = Visit::visit(statement.as_ref(), &mut names);
    }
    if names.empty_projection {
        return Err("a SELECT must name at least one result column".to_string());
    }
    Ok(names.tables)
}

/// The names found so far, each once, and whether a SELECT has no projection.
#[derive(Default)]
struct Names {
    tables: Vec<String>,
    empty_projection: bool,
}

impl Names {
    fn add(&mut self, name: String) {
        if !self.tables.contains(&name) {
            self.tables.push(name);
        }
    }
}

impl Visitor for Names {
    type Break = ();

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if select.projection.is_empty() {
            self.empty_projection = true;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        let TableFactor::Table { name, args, .. } = factor else {
            return ControlFlow::Continue(());
        };
        match args {
            None => {
                if let Some(ObjectNamePart::Identifier(ident)) = name.0.last() {
                    self.add(folded(ident));
                }
            }
            Some(args) => {
                let function = name.to_string().to_lowercase();
                let at: &[usize] = if WALKS.contains(&function.as_str()) {
                    &WALK_TABLES
                } else {
                    &FIRST
                };
                for &i in at {
                    if let Some(table) = args.args.get(i).and_then(string_arg) {
                        self.add(table.to_string());
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::tables;

    #[test]
    fn a_plain_statement_names_its_tables_as_the_engine_folds_them() {
        assert_eq!(
            tables("SELECT \"osid\" FROM \"os_Logs\" l JOIN os_Users u ON l.u = u.id").unwrap(),
            vec!["os_Logs", "os_users"]
        );
    }

    #[test]
    fn a_union_and_a_subquery_in_an_expression_name_theirs() {
        assert_eq!(
            tables(
                "(SELECT 1 FROM \"os_a\" UNION ALL SELECT 1 FROM \"os_b\") \
                 UNION ALL SELECT 1 FROM \"os_c\" WHERE osid IN (SELECT osid FROM \"os_d\")"
            )
            .unwrap(),
            vec!["os_a", "os_b", "os_c", "os_d"]
        );
    }

    #[test]
    fn a_search_names_its_table_first_and_a_walk_names_three() {
        assert_eq!(
            tables(
                "SELECT * FROM vector_search('os_items', 'emb', '1.0,0.5', 3) \
                 JOIN graph_walk('os_edges', 'os_nodes', 'os_seeds', '[\"a\"]', 2, 10) w ON true \
                 JOIN infino_search('os_other') s ON true"
            )
            .unwrap(),
            vec!["os_items", "os_edges", "os_nodes", "os_seeds", "os_other"]
        );
    }

    #[test]
    fn a_name_appears_once_and_a_with_name_is_listed_for_the_caller_to_skip() {
        assert_eq!(
            tables("WITH t AS (SELECT * FROM \"os_a\") SELECT * FROM t JOIN \"os_a\" a ON true")
                .unwrap(),
            vec!["os_a", "t"]
        );
    }

    #[test]
    fn a_statement_that_does_not_parse_is_an_error() {
        assert!(tables("SELECT FROM WHERE").is_err());
    }

    #[test]
    fn a_select_with_no_result_column_is_an_error() {
        assert_eq!(
            tables("SELECT FROM \"os_a\"").unwrap_err(),
            "a SELECT must name at least one result column"
        );
        assert_eq!(
            tables("SELECT 1 FROM \"os_a\" WHERE osid IN (SELECT FROM \"os_b\")").unwrap_err(),
            "a SELECT must name at least one result column"
        );
    }
}
