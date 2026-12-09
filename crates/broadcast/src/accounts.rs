//! Local accounts a downstream login is checked against.
//!
//! These are the rebroadcast server's own logins. The login this server sends
//! upstream is separate and never reaches a downstream client.

use std::fmt;

use crate::{BroadcastError, Compression};

// field widths of a `SoupBinTCP` Login Request
const USERNAME_LEN: usize = 6;
const PASSWORD_LEN: usize = 10;

/// One downstream login. `Debug` prints the password as `[REDACTED]`.
#[derive(Clone)]
pub struct Account {
    /// User name, at most 6 printable ASCII bytes with no space inside; case
    /// does not matter.
    pub username: String,
    /// Password, at most 10 printable ASCII bytes with no space inside; case
    /// does not matter.
    pub password: String,
    /// The stream this account's clients receive; `None` takes the
    /// listener's [`SessionLimits::compression`](crate::SessionLimits).
    pub compression: Option<Compression>,
}

impl fmt::Debug for Account {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Account")
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("compression", &self.compression)
            .finish()
    }
}

/// Which account a login matched; valid for the [`Accounts`] that returned it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AccountId(u16);

struct Entry {
    // upper-cased and trimmed, as reported by `Accounts::username`
    name: String,
    username: [u8; USERNAME_LEN],
    password: [u8; PASSWORD_LEN],
    compression: Option<Compression>,
}

/// The account list, with each field upper-cased and space padded to its
/// login width so a check is a fixed-size compare.
pub struct Accounts {
    entries: Vec<Entry>,
}

impl fmt::Debug for Accounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.entries.iter().map(|entry| &entry.name))
            .finish()
    }
}

impl Accounts {
    /// Build the list from `accounts`.
    ///
    /// # Errors
    ///
    /// [`BroadcastError::InvalidAccount`] for an empty user name or password,
    /// a user name over 6 bytes, a password over 10 bytes, a field with a
    /// byte outside printable ASCII or a space inside,
    /// a user name that repeats an earlier one (case ignored), or more than
    /// 65536 accounts.
    pub fn new(accounts: &[Account]) -> Result<Self, BroadcastError> {
        let mut entries: Vec<Entry> = Vec::with_capacity(accounts.len());
        for account in accounts {
            let invalid = |reason| BroadcastError::InvalidAccount {
                username: account.username.clone(),
                reason,
            };

            let username: [u8; USERNAME_LEN] =
                padded(&account.username, &USERNAME).map_err(invalid)?;
            let password: [u8; PASSWORD_LEN] =
                padded(&account.password, &PASSWORD).map_err(invalid)?;
            if entries.iter().any(|entry| entry.username == username) {
                return Err(invalid("user name is already in the list"));
            }
            if entries.len() > usize::from(u16::MAX) {
                return Err(invalid("more than 65536 accounts"));
            }

            entries.push(Entry {
                name: account.username.trim_matches(' ').to_ascii_uppercase(),
                username,
                password,
                compression: account.compression,
            });
        }
        Ok(Self { entries })
    }

    /// The account `username` and `password` log in to, or `None`. Case and
    /// surrounding spaces do not matter in either.
    #[must_use]
    pub fn check(&self, username: &str, password: &str) -> Option<AccountId> {
        let username: [u8; USERNAME_LEN] = padded(username, &USERNAME).ok()?;
        let password: [u8; PASSWORD_LEN] = padded(password, &PASSWORD).ok()?;
        let index = self
            .entries
            .iter()
            .position(|entry| entry.username == username)?;

        // every byte is compared, so timing does not show where a wrong
        // password first differs
        let differing = self.entries[index]
            .password
            .iter()
            .zip(&password)
            .fold(0, |acc, (stored, given)| acc | (stored ^ given));
        if differing != 0 {
            return None;
        }
        u16::try_from(index).ok().map(AccountId)
    }

    /// Upper-cased user name of `id`.
    ///
    /// # Panics
    ///
    /// When `id` came from another `Accounts` with more entries.
    #[must_use]
    pub fn username(&self, id: AccountId) -> &str {
        &self.entries[usize::from(id.0)].name
    }

    /// The stream `id` asked for, or `None` for the listener's.
    ///
    /// # Panics
    ///
    /// When `id` came from another `Accounts` with more entries.
    #[must_use]
    pub fn compression(&self, id: AccountId) -> Option<Compression> {
        self.entries[usize::from(id.0)].compression
    }
}

// why a field is refused, worded per field so the error names it
struct Refusals {
    empty: &'static str,
    not_printable: &'static str,
    too_long: &'static str,
}

const USERNAME: Refusals = Refusals {
    empty: "user name is empty",
    not_printable: "user name must be printable ASCII with no space inside",
    too_long: "user name is longer than 6 bytes",
};
const PASSWORD: Refusals = Refusals {
    empty: "password is empty",
    not_printable: "password must be printable ASCII with no space inside",
    too_long: "password is longer than 10 bytes",
};

// `text` trimmed, upper-cased and space padded to the login field width `N`
fn padded<const N: usize>(text: &str, refusals: &Refusals) -> Result<[u8; N], &'static str> {
    // spaces only: a tab or a line break is a fault in the field, not padding
    let text = text.trim_matches(' ');
    if text.is_empty() {
        return Err(refusals.empty);
    }
    if !text.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(refusals.not_printable);
    }
    if text.len() > N {
        return Err(refusals.too_long);
    }

    let mut field = [b' '; N];
    field[..text.len()].copy_from_slice(text.as_bytes());
    field.make_ascii_uppercase();
    Ok(field)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account(username: &str, password: &str) -> Account {
        Account {
            username: username.into(),
            password: password.into(),
            compression: None,
        }
    }

    fn desks() -> Accounts {
        Accounts::new(&[account("DESK01", "s3cretpass"), account("desk02", "Other")])
            .expect("valid accounts")
    }

    #[test]
    fn check_ignores_case_and_padding() {
        let accounts = desks();

        let first = accounts.check("desk01  ", " S3CRETPASS ").expect("match");
        assert_eq!(accounts.username(first), "DESK01");
        let second = accounts.check("DESK02", "other").expect("match");
        assert_eq!(accounts.username(second), "DESK02");
        assert_ne!(first, second);
    }

    #[test]
    fn wrong_password_or_user_is_refused() {
        let accounts = desks();

        assert_eq!(accounts.check("DESK01", "wrongpass1"), None);
        assert_eq!(accounts.check("DESK09", "s3cretpass"), None);
        // a prefix of the right password, and the other account's password
        assert_eq!(accounts.check("DESK01", "s3cret"), None);
        assert_eq!(accounts.check("DESK01", "other"), None);
        assert_eq!(accounts.check("DESK01", ""), None);
        assert_eq!(accounts.check("DESK01", "s3cretpass1"), None);
        // one wrong byte at either end of the password
        assert_eq!(accounts.check("DESK01", "x3cretpass"), None);
        assert_eq!(accounts.check("DESK01", "s3cretpasx"), None);
        // a line break is not padding
        assert_eq!(accounts.check("DESK02", "other\n"), None);
        assert_eq!(accounts.check("DESK0\t", "other"), None);
    }

    #[test]
    fn new_validates_entries() {
        Accounts::new(&[account("ABCDEF", "0123456789")]).expect("fields at full width");

        for (entries, want) in [
            (
                vec![account("ABCDEFG", "pw")],
                "user name is longer than 6 bytes",
            ),
            (
                vec![account("USER", "01234567890")],
                "password is longer than 10 bytes",
            ),
            (vec![account("  ", "pw")], "user name is empty"),
            (vec![account("USER", "")], "password is empty"),
            (
                vec![account("US\u{e9}R", "pw")],
                "user name must be printable ASCII with no space inside",
            ),
            (
                vec![account("A\nB", "pw")],
                "user name must be printable ASCII with no space inside",
            ),
            (
                vec![account("USER", "p\u{e4}ss")],
                "password must be printable ASCII with no space inside",
            ),
            (
                vec![account("USER", "pa ss")],
                "password must be printable ASCII with no space inside",
            ),
            (
                vec![account("Desk01", "one"), account("DESK01", "two")],
                "user name is already in the list",
            ),
        ] {
            match Accounts::new(&entries) {
                Err(BroadcastError::InvalidAccount { username, reason }) => {
                    assert_eq!(reason, want, "{entries:?}");
                    assert_eq!(username, entries.last().unwrap().username);
                }
                other => panic!("{entries:?}: got {other:?}, want {want}"),
            }
        }
    }

    #[test]
    fn account_debug_redacts_password() {
        let shown = format!("{:?}", account("DESK01", "s3cretpass"));
        assert!(shown.contains("DESK01"), "{shown}");
        assert!(!shown.contains("s3cretpass"), "{shown}");

        let list = format!("{:?}", desks());
        assert!(!list.to_ascii_lowercase().contains("s3cretpass"), "{list}");
    }
}
