//! The token that a purge has to have.

use std::{fs, hint::black_box, io, path::Path};

use hyper::{HeaderMap, header};

/// The scheme of the `Authorization` that has the token. Its case does not
/// matter.
const SCHEME: &[u8] = b"Bearer";

/// The token of a purge. It has no `Debug`, so that nothing prints it.
pub struct Token(Vec<u8>);

impl Token {
    /// Reads the file at `path`. The token is all of it but for one newline
    /// at its end.
    ///
    /// It is an error, which names the file and does not show what it holds,
    /// when there is no token or it has a byte that is not visible ASCII.
    pub fn load(path: &Path) -> io::Result<Self> {
        let read = fs::read(path).and_then(|text| Self::new(&text).map_err(io::Error::other));
        read.map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("cannot use the token file {}: {error}", path.display()),
            )
        })
    }

    fn new(text: &[u8]) -> Result<Self, &'static str> {
        let token = text.strip_suffix(b"\n").unwrap_or(text);
        if token.is_empty() {
            return Err("it has no token");
        }
        if !token.iter().all(u8::is_ascii_graphic) {
            return Err(
                "the token has a byte that is not visible ASCII, such as a space or a newline",
            );
        }
        Ok(Self(token.to_owned()))
    }

    /// Whether a request with these headers has the token: in its only
    /// `Authorization`, after `Bearer` and one or more spaces.
    ///
    /// The time that this takes says nothing of where another token differs.
    /// It may tell the length of the right one.
    pub fn is_in(&self, headers: &HeaderMap) -> bool {
        let mut lines = headers.get_all(header::AUTHORIZATION).iter();
        let (Some(line), None) = (lines.next(), lines.next()) else {
            return false;
        };
        credentials(line.as_bytes()).is_some_and(|given| is_equal(given, &self.0))
    }
}

/// What follows the scheme `Bearer` and the spaces after it, or `None` when
/// `line` has another scheme or no space.
fn credentials(line: &[u8]) -> Option<&[u8]> {
    let (scheme, rest) = line.split_at_checked(SCHEME.len())?;
    let spaces = rest.iter().take_while(|&&b| b == b' ').count();
    (scheme.eq_ignore_ascii_case(SCHEME) && spaces > 0).then(|| &rest[spaces..])
}

/// Compares every byte, whatever the first ones say.
fn is_equal(a: &[u8], b: &[u8]) -> bool {
    let difference = a
        .iter()
        .zip(b)
        // Without `black_box` the compiler may stop at the first difference.
        .fold(0, |difference, (a, b)| black_box(difference | (a ^ b)));
    a.len() == b.len() && difference == 0
}

#[cfg(test)]
mod tests {
    use hyper::header::HeaderValue;
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn a_request_has_the_token_whole_in_its_only_authorization() {
        let token = Token::new(b"abc-1").unwrap();
        for (lines, expected) in [
            (&["Bearer abc-1"][..], true),
            (&["bearer abc-1"], true),
            (&["BEARER   abc-1"], true),
            (&[], false),
            (&["Bearer abc-1", "Bearer abc-1"], false),
            (&["Bearer abc-1", "Basic abc-1"], false),
            (&["Basic abc-1"], false),
            (&["Bearers abc-1"], false),
            (&["Bearerabc-1"], false),
            (&["Bearer\tabc-1"], false),
            (&[" Bearer abc-1"], false),
            (&["abc-1"], false),
            (&["Bearer"], false),
            (&["Bearer "], false),
            (&[""], false),
            (&["Bearer abc"], false),
            (&["Bearer abc-"], false),
            (&["Bearer abc-12"], false),
            (&["Bearer abc-1 "], false),
            (&["Bearer abc-1 abc-1"], false),
            (&["Bearer abc-1, Bearer abc-1"], false),
            (&["Bearer \"abc-1\""], false),
            (&["Bearer abc-2"], false),
            (&["Bearer bbc-1"], false),
            (&["Bearer ABC-1"], false),
            (&["Bearer abc\u{e9}1"], false),
        ] {
            let mut headers = HeaderMap::new();
            for line in lines {
                let line = HeaderValue::from_bytes(line.as_bytes()).unwrap();
                headers.append(header::AUTHORIZATION, line);
            }
            assert_eq!(token.is_in(&headers), expected, "{lines:?}");
        }
    }

    #[test]
    fn a_token_is_the_file_without_one_newline_at_its_end() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("token");
        let no_token = Err("it has no token");
        let invalid =
            Err("the token has a byte that is not visible ASCII, such as a space or a newline");
        for (text, expected) in [
            (&b"abc"[..], Ok("abc")),
            (b"abc\n", Ok("abc")),
            (b"!abc~", Ok("!abc~")),
            (b"", no_token),
            (b"\n", no_token),
            (b"\n\n", invalid),
            (b"abc\n\n", invalid),
            (b"abc\r\n", invalid),
            (b"\nabc", invalid),
            (b"abc abc", invalid),
            (b" abc", invalid),
            (b"abc ", invalid),
            (b"a\tbc", invalid),
            (b"abc\0", invalid),
            (b"abc\x7f", invalid),
            (b"abc\xe9", invalid),
        ] {
            fs::write(&path, text).unwrap();
            let loaded = Token::load(&path).map(|token| String::from_utf8(token.0).unwrap());
            let expected = expected.map(str::to_owned).map_err(|why| {
                let path = path.display();
                format!("cannot use the token file {path}: {why}")
            });
            let text = String::from_utf8_lossy(text);
            assert_eq!(loaded.map_err(|e| e.to_string()), expected, "{text:?}");
        }
    }

    #[test]
    fn a_token_file_that_cannot_be_read_is_named() {
        let error = Token::load(Path::new("/nonexistent/token")).err().unwrap();
        assert_eq!(
            error.to_string(),
            "cannot use the token file /nonexistent/token: No such file or directory (os error 2)"
        );
    }
}
