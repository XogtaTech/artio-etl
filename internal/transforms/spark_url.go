package transforms

// parse_url and the URL codecs, after java.net.URI as Spark uses it.
//
// The part names are Spark's, upper case and case-sensitive: parse_url(u,
// 'host') answers null where parse_url(u, 'HOST') answers the host. A part the
// URL does not have is null, not an empty string, and PORT is not a part
// Spark extracts. A URL java.net.URI would refuse (a space, a stray quote) is
// an error in parse_url and a null in try_parse_url.

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/xogtatech/artio-etl/internal/frame"
)

var schemeRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.\-]*:`)

// uriParts is a URL split the way java.net.URI does; nil strings are absent.
type uriParts struct {
	scheme, userinfo, host, path, query, fragment, authority *string
}

func strp(s string) *string { return &s }

func parseURI(raw string) (uriParts, error) {
	var p uriParts
	if strings.ContainsAny(raw, " \"<>\\^`{|}") {
		return p, fmt.Errorf("INVALID_URL: the url is invalid: %q", raw)
	}
	rest := raw
	if i := strings.IndexByte(rest, '#'); i >= 0 {
		p.fragment = strp(rest[i+1:])
		rest = rest[:i]
	}
	opaque := false
	if m := schemeRE.FindString(rest); m != "" {
		p.scheme = strp(m[:len(m)-1])
		rest = rest[len(m):]
		opaque = !strings.HasPrefix(rest, "/")
	}
	if opaque {
		return p, nil
	}
	if i := strings.IndexByte(rest, '?'); i >= 0 {
		p.query = strp(rest[i+1:])
		rest = rest[:i]
	}
	if strings.HasPrefix(rest, "//") {
		rest = rest[2:]
		end := strings.IndexByte(rest, '/')
		if end < 0 {
			end = len(rest)
		}
		auth := rest[:end]
		rest = rest[end:]
		if auth != "" {
			p.authority = strp(auth)
			hostport := auth
			if i := strings.IndexByte(auth, '@'); i >= 0 {
				p.userinfo = strp(auth[:i])
				hostport = auth[i+1:]
			}
			host := hostport
			if strings.HasPrefix(hostport, "[") {
				if j := strings.IndexByte(hostport, ']'); j >= 0 {
					host = hostport[:j+1]
				}
			} else if j := strings.LastIndexByte(hostport, ':'); j >= 0 {
				host = hostport[:j]
			}
			if host != "" {
				p.host = strp(host)
			}
		}
	}
	p.path = strp(rest)
	return p, nil
}

func parseURLPart(raw, part string, key *string) (frame.Value, error) {
	null := frame.NullOf(frame.KindString)
	p, err := parseURI(strings.TrimSpace(raw))
	if err != nil {
		return null, err
	}
	pick := func(s *string) (frame.Value, error) {
		if s == nil {
			return null, nil
		}
		return frame.Str(*s), nil
	}
	switch part {
	case "HOST":
		return pick(p.host)
	case "PATH":
		return pick(p.path)
	case "QUERY":
		if key == nil {
			return pick(p.query)
		}
		if p.query == nil {
			return null, nil
		}
		re, err := regexp.Compile("(&|^)" + *key + "=([^&]*)")
		if err != nil {
			return null, nil
		}
		m := re.FindStringSubmatch(*p.query)
		if m == nil {
			return null, nil
		}
		return frame.Str(m[2]), nil
	case "REF":
		return pick(p.fragment)
	case "PROTOCOL":
		return pick(p.scheme)
	case "FILE":
		if p.path == nil {
			return null, nil
		}
		f := *p.path
		if p.query != nil {
			f += "?" + *p.query
		}
		return frame.Str(f), nil
	case "AUTHORITY":
		return pick(p.authority)
	case "USERINFO":
		return pick(p.userinfo)
	}
	return null, nil
}

func init() {
	parse := func(name string, lenient bool) {
		register(name, "string", frame.KindString, false, func(o frame.Value, args []resolved) (frame.Value, error) {
			if len(args) < 1 {
				return frame.Value{}, fmt.Errorf("ARGUMENT_COUNT: %s needs a part to extract", name)
			}
			var key *string
			if len(args) > 1 {
				k := args[1].asString()
				key = &k
			}
			v, err := parseURLPart(o.String(), args[0].asString(), key)
			if err != nil && lenient {
				return frame.NullOf(frame.KindString), nil
			}
			return v, err
		})
	}
	parse("parse_url", false)
	parse("try_parse_url", true)

	register("url_decode", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		d, err := url.QueryUnescape(o.String())
		if err != nil {
			return frame.Value{}, fmt.Errorf("CANNOT_DECODE_URL: the input url is not valid: %q", o.String())
		}
		return frame.Str(d), nil
	})
	register("try_url_decode", "string", frame.KindString, false, func(o frame.Value, _ []resolved) (frame.Value, error) {
		d, err := url.QueryUnescape(o.String())
		if err != nil {
			return frame.NullOf(frame.KindString), nil
		}
		return frame.Str(d), nil
	})
}
