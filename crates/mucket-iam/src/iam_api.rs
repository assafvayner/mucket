use http::StatusCode;
use mucket_store::{IamUser, StoreError};

use crate::credentials;
use crate::identity::user_arn;
use crate::query::{Params, QueryError, elem, iso8601};
use crate::route::Call;

const MAX_USER_NAME: usize = 64;
const DEFAULT_MAX_ITEMS: u32 = 100;
const MAX_ITEMS: u32 = 1000;

/// Runs one IAM action; `Some` is the inner XML of its `<{Action}Result>`.
pub(crate) async fn dispatch(call: &Call<'_>, action: &str) -> Result<Option<String>, QueryError> {
    match action {
        "CreateUser" => create_user(call).await.map(Some),
        "GetUser" => get_user(call).await.map(Some),
        "DeleteUser" => delete_user(call).await.map(|()| None),
        "ListUsers" => list_users(call).await.map(Some),
        other => Err(QueryError::not_implemented(&format!("IAM action {other}"))),
    }
}

async fn create_user(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName", "Path"])?;
    let name = user_name(&call.params)?;
    root_path(&call.params, "Path")?;
    let unique_id = credentials::user_id().map_err(|_| {
        tracing::error!("generating a user id");
        QueryError::service_failure()
    })?;
    let user = call
        .identities
        .store()
        .create_user(name, &unique_id)
        .await
        .map_err(|e| match e {
            StoreError::EntityAlreadyExists => QueryError::new(
                StatusCode::CONFLICT,
                "EntityAlreadyExists",
                format!("User with name {name} already exists."),
            ),
            e => e.into(),
        })?;
    Ok(user_xml(call, &user))
}

async fn get_user(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["UserName"])?;
    let name = user_name(&call.params)?;
    let user = call
        .identities
        .store()
        .get_user(name)
        .await
        .map_err(|e| no_such_user(e, name))?;
    Ok(user_xml(call, &user))
}

async fn delete_user(call: &Call<'_>) -> Result<(), QueryError> {
    call.params.only(&["UserName"])?;
    let name = user_name(&call.params)?;
    call.identities
        .store()
        .delete_user(name)
        .await
        .map_err(|e| no_such_user(e, name))
}

async fn list_users(call: &Call<'_>) -> Result<String, QueryError> {
    call.params.only(&["PathPrefix", "MaxItems", "Marker"])?;
    root_path(&call.params, "PathPrefix")?;
    let max_items = max_items(&call.params)?;
    let page = call
        .identities
        .store()
        .list_users(call.params.get("Marker"), max_items)
        .await?;
    let members: String = page
        .items
        .iter()
        .map(|user| format!("<member>{}</member>", user_fields(call, user)))
        .collect();
    let marker = page
        .next
        .as_deref()
        .map(|next| elem("Marker", next))
        .unwrap_or_default();
    Ok(format!(
        "<Users>{members}</Users><IsTruncated>{}</IsTruncated>{marker}",
        page.next.is_some()
    ))
}

fn no_such_user(e: StoreError, name: &str) -> QueryError {
    match e {
        StoreError::NoSuchEntity => QueryError::new(
            StatusCode::NOT_FOUND,
            "NoSuchEntity",
            format!("The user with name {name} cannot be found."),
        ),
        e => e.into(),
    }
}

fn user_xml(call: &Call<'_>, user: &IamUser) -> String {
    format!("<User>{}</User>", user_fields(call, user))
}

fn user_fields(call: &Call<'_>, user: &IamUser) -> String {
    [
        elem("Path", "/"),
        elem("UserName", &user.name),
        elem("UserId", &user.unique_id),
        elem("Arn", &user_arn(call.identities.account_id(), &user.name)),
        elem("CreateDate", &iso8601(user.created)),
    ]
    .concat()
}

fn user_name(params: &Params) -> Result<&str, QueryError> {
    let name = params.require("UserName")?;
    check_name(name, "userName", MAX_USER_NAME)?;
    Ok(name)
}

/// IAM's name rule `[\w+=,.@-]+` (ASCII), 1 to `max` characters. `*` and `?` are excluded, so a
/// name substituted for `${aws:username}` never acts as a wildcard.
pub(crate) fn check_name(value: &str, field: &str, max: usize) -> Result<(), QueryError> {
    if value.is_empty() || value.len() > max {
        return Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: \
             Member must have length between 1 and {max}"
        )));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@-".contains(&b))
    {
        return Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: \
             Member must satisfy regular expression pattern: [\\w+=,.@-]+"
        )));
    }
    Ok(())
}

fn root_path(params: &Params, name: &str) -> Result<(), QueryError> {
    match params.get(name) {
        None | Some("/") => Ok(()),
        Some(_) => Err(QueryError::not_implemented(&format!("{name} other than /"))),
    }
}

fn max_items(params: &Params) -> Result<u32, QueryError> {
    let Some(value) = params.get("MaxItems") else {
        return Ok(DEFAULT_MAX_ITEMS);
    };
    match value.parse::<u32>() {
        Ok(n) if (1..=MAX_ITEMS).contains(&n) => Ok(n),
        _ => Err(QueryError::validation(format!(
            "1 validation error detected: Value '{value}' at 'maxItems' failed to satisfy constraint: \
             Member must have value between 1 and {MAX_ITEMS}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_name_rules() {
        for ok in ["a", "Alice_1+=,.@-", &"a".repeat(64)] {
            assert_eq!(check_name(ok, "userName", MAX_USER_NAME), Ok(()), "{ok}");
        }
        for bad in [
            "",
            &"a".repeat(65),
            "a b",
            "a*",
            "a?",
            "a/b",
            "${aws:username}",
            "é",
        ] {
            let e = check_name(bad, "userName", MAX_USER_NAME).unwrap_err();
            assert_eq!(
                (e.status, e.code),
                (StatusCode::BAD_REQUEST, "ValidationError"),
                "{bad}"
            );
        }
    }

    #[test]
    fn max_items_bounds() {
        let parse = |query: &str| max_items(&Params::parse(Some(query), b"").unwrap());
        assert_eq!(parse(""), Ok(DEFAULT_MAX_ITEMS));
        assert_eq!(parse("MaxItems=1"), Ok(1));
        assert_eq!(parse("MaxItems=1000"), Ok(1000));
        for bad in ["MaxItems=0", "MaxItems=1001", "MaxItems=x", "MaxItems=-1"] {
            assert_eq!(parse(bad).unwrap_err().code, "ValidationError", "{bad}");
        }
    }
}
