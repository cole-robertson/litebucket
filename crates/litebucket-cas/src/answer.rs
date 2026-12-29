//! What an error may repeat of a server's answer. S3 sends back whose key it was and the whole text that was signed, and with temporary keys, the
//! session token is in there. Errors end up in logs and error trackers.
use std::cmp::Reverse;

/// An address that somebody has set, for a message: without a name and a password before an `@`, and without whatever follows a `?`. A password can have
/// a `/` or an `@` in it, so the last `@` counts.
pub(crate) fn address(typed: &str) -> String {
    let (hidden, shown) = typed.rsplit_once('@').map_or((None, typed), |(before, after)| (Some(before), after));
    let shown = shown.split_once('?').map_or(shown.to_string(), |(shown, _)| format!("{shown}?…"));
    let Some(hidden) = hidden else { return shown };
    let scheme = hidden.split_once("://").map(|(scheme, _)| scheme).filter(|scheme| scheme.len() < 8 && scheme.bytes().all(|b| b.is_ascii_alphabetic()));
    let scheme = scheme.map_or(String::new(), |scheme| format!("{scheme}://"));
    // The `@` can also be behind a `?`. Then what follows it is a part of that.
    if hidden.contains('?') { format!("{scheme}…") } else { format!("{scheme}…@{shown}") }
}

/// What is wrong with a JSON text. It says so with the value that is wrong, and in an answer with credentials, that can be all of them.
pub(crate) fn json(error: &serde_json::Error) -> String {
    let text = error.to_string();
    match (text.find('"'), text.rfind('"')) {
        (Some(from), Some(to)) if from < to => format!("{}…{}", &text[..=from], &text[to..]),
        _ => text,
    }
}

/// Of an `<Error>`. The last two tell somebody with a wrong region or address what to change.
const MAY_STAY: [&str; 5] = ["Code", "Message", "RequestId", "Region", "Endpoint"];

/// `secrets` are those that were sent along: a proxy's page can repeat our headers.
pub(crate) fn short(body: &str, secrets: &[&str]) -> String {
    let is_error = body.split('<').skip(1).any(is_called_error);
    without(if is_error { of_an_error(body) } else { body.into() }, secrets)
}

/// If it's cut off, or has something twice, nobody knows what it is. Then only the code stays, if that's a single word.
fn of_an_error(xml: &str) -> String {
    let texts = texts(xml);
    let all = |field: &'static str| texts.iter().filter(move |(name, _)| *name == field).map(|(_, text)| *text);
    let is_clear = xml.split("</").skip(1).any(is_called_error) && MAY_STAY.iter().all(|field| all(field).count() <= 1);
    let is_word = |text: &&str| text.len() <= 64 && text.bytes().all(|b| b.is_ascii_alphanumeric());
    let fields = if is_clear { &MAY_STAY[..] } else { &MAY_STAY[..1] };
    let fields = fields.iter().filter_map(|field| Some((field, all(field).next().filter(|text| is_clear || is_word(text))?)));
    // Never empty: without a body, a 404 means that the bucket isn't there.
    format!("<Error>{}</Error>", fields.map(|(field, text)| format!("<{field}>{text}</{field}>")).collect::<String>())
}

/// The first 200 characters of an answer that isn't what it should be.
pub(crate) fn begin(body: &str, secrets: &[&str]) -> String {
    short(body, secrets).chars().take(200).collect()
}

fn is_called_error(tag: &str) -> bool {
    without_namespace(name(tag)) == "Error"
}

fn name(tag: &str) -> &str {
    tag.split(|c: char| c == '>' || c == '/' || c.is_whitespace()).next().unwrap_or_default()
}

fn without_namespace(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or_default()
}

/// The elements that have only a text in them. One that is cut off isn't among them.
fn texts(xml: &str) -> Vec<(&str, &str)> {
    let parts: Vec<_> = xml.split('<').skip(1).collect();
    let texts = parts.windows(2).filter_map(|two| {
        let (tag, text) = two[0].split_once('>')?;
        let end = two[1].strip_prefix('/')?;
        (name(tag) == name(end) && end.contains('>')).then_some((without_namespace(name(tag)), text.trim()))
    });
    texts.collect()
}

fn without(mut text: String, secrets: &[&str]) -> String {
    // Their parts, too: a page can write `/`, `+` and `=` in another way.
    let parts = secrets.iter().flat_map(|secret| std::iter::once(*secret).chain(secret.split(|c: char| !c.is_ascii_alphanumeric())));
    let mut parts: Vec<_> = parts.filter(|part| part.len() >= 8).collect();
    parts.sort_by_key(|part| Reverse(part.len()));
    for part in parts {
        if text.contains(part) {
            text = text.replace(part, "[hidden]");
        }
    }
    text
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::{Read, Write};

    pub(crate) const KEY: &str = "AKIAMADEUPKEYID";
    pub(crate) const TOKEN: &str = "FwoGZXIvYXdzEBYaDMADE/UPuPmade+upTOKENmadeUPmade==";

    /// Its address. It answers each request with what `answer` makes of the whole request.
    pub(crate) fn server(answer: impl Fn(&str) -> (u16, String) + Send + 'static) -> String {
        let door = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", door.local_addr().unwrap());
        std::thread::spawn(move || {
            for mut stream in door.incoming().flatten() {
                let (mut request, mut part) = (Vec::new(), [0; 4096]);
                let is_whole = |request: &[u8]| {
                    let text = String::from_utf8_lossy(request).to_ascii_lowercase();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else { return false };
                    let length = head.lines().find_map(|line| line.strip_prefix("content-length: "));
                    body.len() >= length.map_or(0, |length| length.parse().unwrap())
                };
                while !is_whole(&request) {
                    match stream.read(&mut part) {
                        Ok(n) if n > 0 => request.extend_from_slice(&part[..n]),
                        _ => break,
                    }
                }
                let (status, body) = answer(&String::from_utf8_lossy(&request));
                let _ = write!(stream, "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            }
        });
        url
    }

    /// As S3 writes it, all in one: a wrong key, a wrong secret, and a token that has run out.
    fn from_s3(code: &str) -> String {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>It doesn't fit.</Message><AWSAccessKeyId>{KEY}</AWSAccessKeyId>\
             <Token-0>{TOKEN}</Token-0><StringToSign>AWS4-HMAC-SHA256\n20261229T000000Z</StringToSign><SignatureProvided>5161</SignatureProvided>\
             <StringToSignBytes>41 57</StringToSignBytes><CanonicalRequest>PUT\n/app/ltx/1.ltx\n\nx-amz-security-token:{TOKEN}\n</CanonicalRequest>\
             <CanonicalRequestBytes>50 55</CanonicalRequestBytes><RequestId>4442587FB7D0A2F9</RequestId><HostId>q/8pW</HostId></Error>"
        )
    }

    #[test]
    fn only_what_is_known_to_be_harmless_stays() {
        let short = |body: &str| short(body, &[KEY, "", TOKEN]);
        let known = |code: &str| format!("<Error><Code>{code}</Code><Message>It doesn't fit.</Message><RequestId>4442587FB7D0A2F9</RequestId></Error>");
        for code in ["InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken", "TokenRefreshRequired", "NoSuchBucket"] {
            assert_eq!(short(&from_s3(code)), known(code));
        }
        let elsewhere = "<Error><Code>PermanentRedirect</Code><Message>Use this one.</Message><Bucket>b</Bucket><Endpoint>b.s3.eu-west-1.amazonaws.com</Endpoint>\
                         <Region>eu-west-1</Region><NewField>AKIA</NewField></Error>";
        assert_eq!(
            short(elsewhere),
            "<Error><Code>PermanentRedirect</Code><Message>Use this one.</Message><Region>eu-west-1</Region><Endpoint>b.s3.eu-west-1.amazonaws.com</Endpoint></Error>"
        );
        // With namespaces, and STS puts its number outside.
        let with = "<Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Code>A</Code><HostId>x</HostId></Error>";
        assert_eq!(short(with), "<Error><Code>A</Code></Error>");
        assert_eq!(short("<s3:Error><s3:Code>A</s3:Code><s3:HostId>x</s3:HostId></s3:Error>"), "<Error><Code>A</Code></Error>");
        let sts = "<ErrorResponse><Error><Type>Sender</Type><Code>A</Code><Message>m</Message></Error><RequestId>r</RequestId></ErrorResponse>";
        assert_eq!(short(sts), "<Error><Code>A</Code><Message>m</Message><RequestId>r</RequestId></Error>");
    }

    #[test]
    fn a_password_in_an_address_stays_out_of_messages() {
        for (typed, shown) in [
            ("127.0.0.1:9000", "127.0.0.1:9000"),
            ("https://host:9000/path", "https://host:9000/path"),
            ("https://me:pass@host:9000/path", "https://…@host:9000/path"),
            ("HTTP://me:pass@host", "HTTP://…@host"),
            ("me:pass@host", "…@host"),
            // As a key of AWS can be.
            ("https://me:pa/ss@host", "https://…@host"),
            ("https://me:p@ss@host", "https://…@host"),
            ("me:pa://ss@host", "…@host"),
            ("https://host/pa@th", "https://…@th"),
            ("https://host/path?key=pass", "https://host/path?…"),
            ("https://me:pass@host?key=pass", "https://…@host?…"),
            ("https://me:pa?ss@host", "https://…"),
            ("https://host?key=pa@ss", "https://…"),
        ] {
            assert_eq!(address(typed), shown, "{typed}");
        }
    }

    #[test]
    fn what_is_wrong_with_a_json_text_comes_without_its_values() {
        let error = |text: &str| json(&serde_json::from_str::<std::collections::BTreeMap<String, u8>>(text).unwrap_err());
        assert_eq!(error("\"all \\\"of\\\" it\""), "invalid type: string \"…\", expected a map at line 1 column 15");
        assert_eq!(error("{\"a\": "), "EOF while parsing a value at line 1 column 6");
    }

    #[test]
    fn of_an_odd_one_only_the_code_stays() {
        let whole = from_s3("ExpiredToken");
        // Wherever it's cut off.
        for end in 0..whole.len() - "</Error>".len() {
            let begins = &whole[..end];
            let short = short(begins, &[KEY, TOKEN]);
            let known = ["<Error></Error>", "<Error><Code>ExpiredToken</Code></Error>"].contains(&short.as_str());
            assert!(known || !begins.contains("<Error>") && short == begins, "{begins} became {short}");
        }
        for (odd, stays) in [
            ("<Error><Code>A</Code><Message>m</Message><Message>n</Message></Error>", "<Error><Code>A</Code></Error>"),
            ("<Error><Code>A</Code><Code>B</Code><Message>m</Message></Error>", "<Error><Code>A</Code></Error>"),
            ("<Error><Code>not a word</Code><Message>m</Message>", "<Error></Error>"),
            ("<Error><Code>A</Code><Message>m <b>n</b></Message></Error>", "<Error><Code>A</Code></Error>"),
            ("<Error><Message><![CDATA[<x>]]></Message><Code/></Error>", "<Error></Error>"),
            ("<Error/>", "<Error></Error>"),
        ] {
            assert_eq!(short(odd, &[]), stays, "{odd}");
        }
    }

    /// A 404 without a body means that the bucket isn't there, and then we make one.
    #[test]
    fn nothing_becomes_empty_that_was_not() {
        for body in ["<Error/>", "<Error>", "<Error><Key>k</Key></Error>", "<Error><Code></Code></Error>", "<Error><Code>two words</Code>", "<", " ", KEY] {
            assert!(!short(body, &[KEY]).is_empty(), "{body}");
        }
        assert_eq!(short("", &[KEY]), "");
    }

    #[test]
    fn a_page_from_a_proxy_stays_without_what_we_sent() {
        let page = |token: &str| format!("<html><h1>502</h1>\n<pre>authorization: Credential={KEY}/20261229\nx-amz-security-token: {token}</pre></html>");
        let short = |token: &str| short(&page(token), &[KEY, "a secret that nobody sends", TOKEN]);
        assert_eq!(short(TOKEN), page("[hidden]").replace(KEY, "[hidden]"));
        for (slash, plus, is) in [("%2F", "%2B", "%3D"), ("&#x2F;", "&#43;", "&#61;"), ("\\/", "+", "=")] {
            let short = short(&TOKEN.replace('/', slash).replace('+', plus).replace('=', is));
            assert!(!TOKEN.split(['/', '+', '=']).any(|part| part.len() >= 8 && short.contains(part)), "{short}");
        }
        // A short one could be a word of the page.
        assert_eq!(super::short("<p>502: the key is test</p>", &["test", "502", ""]), "<p>502: the key is test</p>");
        assert_eq!(super::short("", &[KEY]), "");
        // Not in the middle of a secret.
        assert_eq!(begin(&format!("{}{TOKEN}", "x".repeat(190)), &[TOKEN]), format!("{}[hidden]", "x".repeat(190)));
    }
}
