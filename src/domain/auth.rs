use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthUser {
    pub user_id: Uuid,
    pub email: String,
    pub perms: Vec<String>,
}

impl AuthUser {
    pub fn has_permission(&self, permission_id: &str) -> bool {
        self.perms
            .iter()
            .any(|permission| permission == permission_id)
    }
}
