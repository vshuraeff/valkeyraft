//! which subscribers an ACL write closes (decisions B6). the rule is valkey's, read in acl.c of 9.2.2
//! and compared with it by the scenario `b6_acl_writes_close_the_subscribers_valkey_closes`:
//!
//! - SETUSER judges every subscriber signed in as the user, whatever the write changes, also one
//!   that subscribed as another user. it judges none when the user had no channel pattern but those of
//!   roles it still holds: valkey compares the patterns by address, and only a role's are the same
//!   after the write.
//! - SETROLE judges every subscriber of every user that holds the role.
//! - DELUSER closes every subscriber of the user. DELROLE closes none: valkey refuses it for a role
//!   that a user holds.
//! - a subscriber that is judged is closed unless the patterns that the user has now, from every
//!   selector and role, cover all its subscriptions (`Subscribers::revoke`).
//! - a write that the backend refuses closes none.
//!
//! the cost is that of the users the write names or that hold its role: their facts, and their
//! subscribers' names against their patterns. no other client's subscriptions are looked at.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use valkeyraft_cmd::acl::{backend_user, client_user};
use valkeyraft_proto::Value;

use super::Backend;
use crate::auth::{Selector, UserFacts};
use crate::pinned::Subscribers;

/// an ACL write that can close subscribers, with client user names
pub(super) enum AclWrite {
    SetUser(Bytes),
    DelUser(BTreeSet<Bytes>),
    SetRole(Bytes),
}

impl AclWrite {
    /// an ACL write is alone in its entry and comes first in it
    pub(super) fn of(value: &Value) -> Option<AclWrite> {
        let Value::Entry(entry) = value else {
            return None;
        };
        let [acl, sub, names @ ..] = entry.cmds.first()?.as_slice() else {
            return None;
        };
        let client = |name: &Bytes| client_user(name).map(Bytes::copy_from_slice);
        match (&acl[..], &sub[..]) {
            (b"ACL", b"SETUSER") => client(names.first()?).map(AclWrite::SetUser),
            (b"ACL", b"DELUSER") => {
                Some(AclWrite::DelUser(names.iter().filter_map(client).collect()))
            }
            (b"ACL", b"SETROLE") => names.first().cloned().map(AclWrite::SetRole),
            _ => None,
        }
    }

    /// those of the users that have subscribers whose subscribers it can close
    pub(super) fn concerns(&self, subscribers: &Subscribers) -> BTreeSet<Bytes> {
        let mut users = subscribers.users();
        users.retain(|user| match self {
            AclWrite::SetUser(written) => user == written,
            AclWrite::DelUser(deleted) => deleted.contains(user),
            AclWrite::SetRole(_) => true,
        });
        users
    }
}

fn channels(selectors: &[Selector]) -> BTreeSet<Bytes> {
    selectors.iter().flat_map(Selector::channels).collect()
}

impl Backend {
    /// what the rule needs of the state before the write: the user that SETUSER changes
    pub(super) async fn before(
        &self,
        write: &AclWrite,
    ) -> valkeyraft_backend::Result<Option<UserFacts>> {
        let AclWrite::SetUser(user) = write else {
            return Ok(None);
        };
        Ok(self.facts([user]).await?.pop().flatten())
    }

    /// closes the subscribers that `write`, just applied, takes a permission from. two round trips,
    /// however many users and roles there are, and one more when a subscriber is closed
    pub(super) async fn revoke(
        &mut self,
        subscribers: &Subscribers,
        write: &AclWrite,
        before: Option<UserFacts>,
    ) -> valkeyraft_backend::Result<()> {
        let users = write.concerns(subscribers);
        let facts = self.facts(&users).await?;
        let held = facts.iter().chain([&before]).flatten();
        let roles: BTreeSet<_> = held.flat_map(|facts| &facts.roles).collect();
        let replies = self.read_each("GETROLE", roles.iter().copied().cloned());
        // None: a reply that cannot be read, so the role may have had any pattern
        let granted: BTreeMap<_, _> = roles
            .iter()
            .zip(replies.await?)
            .map(|(role, reply)| (*role, Selector::of_role(&reply).map(|s| channels(&s))))
            .collect();
        // whether all that the user had comes from roles it still holds
        let unchanged = |before: &UserFacts, now: &UserFacts| {
            let empty = |role| granted[role].as_ref().is_some_and(BTreeSet::is_empty);
            let kept = |role| now.roles.contains(role) || empty(role);
            channels(&before.selectors).is_empty() && before.roles.iter().all(kept)
        };
        let mut closed = Vec::new();
        for (user, facts) in users.iter().zip(&facts) {
            // a user that is gone, or a reply that cannot be read, permits nothing
            let mut allowed = BTreeSet::new();
            if let Some(now) = facts {
                let judged = match write {
                    AclWrite::SetUser(_) => !before.as_ref().is_some_and(|b| unchanged(b, now)),
                    AclWrite::SetRole(role) => now.roles.contains(role),
                    AclWrite::DelUser(_) => true,
                };
                allowed = channels(&now.selectors);
                let roles = now.roles.iter();
                allowed.extend(roles.filter_map(|role| granted[role].clone()).flatten());
                if !judged || allowed.contains(b"*".as_slice()) {
                    continue;
                }
            }
            closed.extend(subscribers.revoke(user, &allowed));
        }
        // gone before any later entry or read, so that none of them counts these subscribers
        if !closed.is_empty() {
            self.applier.disconnect(&closed).await?;
        }
        Ok(())
    }

    /// ACL GETUSER of client users; None for a missing user, and for a reply that cannot be read
    async fn facts(
        &self,
        users: impl IntoIterator<Item = &Bytes>,
    ) -> valkeyraft_backend::Result<Vec<Option<UserFacts>>> {
        let users = users.into_iter().map(|user| backend_user(user));
        let replies = self.read_each("GETUSER", users).await?;
        let facts = |reply: &Bytes| UserFacts::parse(reply).flatten();
        Ok(replies.iter().map(facts).collect())
    }

    /// `ACL sub name` for each name, in one round trip
    async fn read_each(
        &self,
        sub: &'static str,
        names: impl IntoIterator<Item = Bytes>,
    ) -> valkeyraft_backend::Result<Vec<Bytes>> {
        let cmds: Vec<_> = names
            .into_iter()
            .map(|name| ["ACL".into(), sub.into(), name])
            .collect();
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        self.reads.exec_all(0, false, &cmds).await
    }
}
