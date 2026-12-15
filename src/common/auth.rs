/// Constant-time string comparison to prevent timing attacks
pub fn verify_token(expected: &str, provided: &str) -> bool {
    let expected_bytes = expected.as_bytes();
    let provided_bytes = provided.as_bytes();

    if expected_bytes.len() != provided_bytes.len() {
        return false;
    }

    let mut result = 0u8;
    for (a, b) in expected_bytes.iter().zip(provided_bytes.iter()) {
        result |= a ^ b;
    }

    result == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_verify_token() {
        assert!(verify_token("secret123", "secret123"));
        assert!(!verify_token("secret123", "secret124"));
        assert!(!verify_token("secret123", "secret12"));
        assert!(!verify_token("secret123", "secret1234"));
    }
}
