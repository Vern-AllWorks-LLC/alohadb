/*-------------------------------------------------------------------------
 *
 * restapi_multipart.c
 *	  multipart/form-data parser (RFC 7578, RFC 2046 section 5.1) for
 *	  Storage API uploads.
 *
 *	  The whole body is in memory (the HTTP layer buffers it), so parsing
 *	  is a bounded scan: every part points into the body, nothing is
 *	  copied.  Only what form uploads need is understood: the boundary,
 *	  each part's Content-Disposition (name, filename) and Content-Type.
 *	  Other part headers are ignored, as are the preamble and epilogue.
 *
 *	  No PostgreSQL dependencies (see fuzz/multipart_fuzz.c).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_multipart.c
 *
 *-------------------------------------------------------------------------
 */
#include <string.h>

#include "restapi_multipart.h"

static int
lower(int c)
{
	return (c >= 'A' && c <= 'Z') ? c + ('a' - 'A') : c;
}

/* case-insensitive compare of n bytes */
static int
ci_eq(const char *a, const char *b, size_t n)
{
	size_t		i;

	for (i = 0; i < n; i++)
		if (lower((unsigned char) a[i]) != lower((unsigned char) b[i]))
			return 0;
	return 1;
}

/* first occurrence of needle in hay, or NULL (memmem is not portable) */
static const char *
find_bytes(const char *hay, size_t hlen, const char *needle, size_t nlen)
{
	const char *p = hay;
	const char *end = hay + hlen;

	if (nlen == 0 || hlen < nlen)
		return NULL;
	while ((size_t) (end - p) >= nlen)
	{
		const char *c = memchr(p, needle[0], (end - p) - nlen + 1);

		if (c == NULL)
			return NULL;
		if (memcmp(c, needle, nlen) == 0)
			return c;
		p = c + 1;
	}
	return NULL;
}

/* RFC 2046 bchars */
static int
boundary_char(int c)
{
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c != '\0' && strchr("'()+_,-./:=? ", c) != NULL);
}

int
multipart_boundary(const char *ct, size_t len, char *out, size_t outsz)
{
	static const char type[] = "multipart/form-data";
	size_t		i = 0;

	while (i < len && (ct[i] == ' ' || ct[i] == '\t'))
		i++;
	if (len - i < sizeof(type) - 1 || !ci_eq(ct + i, type, sizeof(type) - 1))
		return -1;
	i += sizeof(type) - 1;

	/* parameters: ; name=value */
	while (i < len)
	{
		size_t		ns,
					nl;
		const char *v;
		size_t		vl = 0;

		while (i < len && (ct[i] == ' ' || ct[i] == '\t'))
			i++;
		if (i >= len)
			break;
		if (ct[i] != ';')
			return -1;
		i++;
		while (i < len && (ct[i] == ' ' || ct[i] == '\t'))
			i++;
		ns = i;
		while (i < len && ct[i] != '=' && ct[i] != ';' && ct[i] != ' ' && ct[i] != '\t')
			i++;
		nl = i - ns;
		while (i < len && (ct[i] == ' ' || ct[i] == '\t'))
			i++;
		if (i >= len || ct[i] != '=')
			return -1;
		i++;
		while (i < len && (ct[i] == ' ' || ct[i] == '\t'))
			i++;
		if (i < len && ct[i] == '"')
		{
			i++;
			v = ct + i;
			while (i < len && ct[i] != '"')
				i++;
			if (i >= len)
				return -1;
			vl = ct + i - v;
			i++;
		}
		else
		{
			v = ct + i;
			while (i < len && ct[i] != ';' && ct[i] != ' ' && ct[i] != '\t')
				i++;
			vl = ct + i - v;
		}
		if (nl == 8 && ci_eq(ct + ns, "boundary", 8))
		{
			size_t		k;

			if (vl == 0 || vl > MULTIPART_MAX_BOUNDARY || vl + 1 > outsz ||
				v[vl - 1] == ' ')
				return -1;
			for (k = 0; k < vl; k++)
				if (!boundary_char((unsigned char) v[k]))
					return -1;
			memcpy(out, v, vl);
			out[vl] = '\0';
			return 0;
		}
	}
	return -1;
}

void
multipart_init(MultipartIter *it, const char *buf, size_t len, const char *boundary)
{
	size_t		bl = strlen(boundary);

	memset(it, 0, sizeof(*it));
	it->buf = buf;
	it->len = len;
	if (bl > MULTIPART_MAX_BOUNDARY)
		bl = MULTIPART_MAX_BOUNDARY;
	memcpy(it->delim, "\r\n--", 4);
	memcpy(it->delim + 4, boundary, bl);
	it->delim_len = bl + 4;
	it->state = bl == 0 ? 2 : 0;
}

/*
 * Parse a parameter value at s (quoted-string or token), up to end.
 * Returns the position after it, or NULL if malformed.
 */
static const char *
param_value(const char *s, const char *end, const char **v, size_t *vl)
{
	if (s < end && *s == '"')
	{
		const char *start = ++s;

		while (s < end && *s != '"')
		{
			if (*s == '\\' && s + 1 < end)
				s++;
			s++;
		}
		if (s >= end)
			return NULL;
		*v = start;
		*vl = s - start;
		return s + 1;
	}
	*v = s;
	while (s < end && *s != ';' && *s != ' ' && *s != '\t')
		s++;
	*vl = s - *v;
	return s;
}

/* Content-Disposition: form-data; name="x"; filename="y" */
static int
parse_disposition(const char *s, const char *end, MultipartPart *part)
{
	while (s < end && (*s == ' ' || *s == '\t'))
		s++;
	if (end - s < 9 || !ci_eq(s, "form-data", 9))
		return -1;
	s += 9;
	while (s < end)
	{
		const char *n;
		size_t		nl;
		const char *v;
		size_t		vl;

		while (s < end && (*s == ' ' || *s == '\t'))
			s++;
		if (s >= end)
			break;
		if (*s != ';')
			return -1;
		s++;
		while (s < end && (*s == ' ' || *s == '\t'))
			s++;
		n = s;
		while (s < end && *s != '=' && *s != ';' && *s != ' ' && *s != '\t')
			s++;
		nl = s - n;
		while (s < end && (*s == ' ' || *s == '\t'))
			s++;
		if (s >= end || *s != '=')
		{
			/* a parameter without a value: tolerate and skip */
			continue;
		}
		s++;
		while (s < end && (*s == ' ' || *s == '\t'))
			s++;
		s = param_value(s, end, &v, &vl);
		if (s == NULL)
			return -1;
		if (nl == 4 && ci_eq(n, "name", 4))
		{
			part->name = v;
			part->name_len = vl;
		}
		else if (nl == 8 && ci_eq(n, "filename", 8))
		{
			part->filename = v;
			part->filename_len = vl;
		}
	}
	return 0;
}

int
multipart_next(MultipartIter *it, MultipartPart *part)
{
	const char *buf = it->buf;
	size_t		len = it->len;
	size_t		pos;
	const char *hdr_end;
	const char *line;
	const char *d;

	memset(part, 0, sizeof(*part));
	if (it->state == 2)
		return 0;

	if (it->state == 0)
	{
		/* first delimiter: at the very start, or after a preamble */
		if (len >= it->delim_len - 2 &&
			memcmp(buf, it->delim + 2, it->delim_len - 2) == 0)
			pos = it->delim_len - 2;
		else
		{
			d = find_bytes(buf, len, it->delim, it->delim_len);
			if (d == NULL)
				return -1;
			pos = (d - buf) + it->delim_len;
		}
		it->state = 1;
	}
	else
		pos = it->pos;

	/* after a delimiter: "--" closes, else padding and CRLF */
	if (len - pos >= 2 && buf[pos] == '-' && buf[pos + 1] == '-')
	{
		it->state = 2;
		return 0;
	}
	while (pos < len && (buf[pos] == ' ' || buf[pos] == '\t'))
		pos++;
	if (len - pos < 2 || buf[pos] != '\r' || buf[pos + 1] != '\n')
		return -1;
	pos += 2;

	/* part headers, up to an empty line */
	if (len - pos >= 2 && buf[pos] == '\r' && buf[pos + 1] == '\n')
		hdr_end = buf + pos;
	else
	{
		size_t		lim = len - pos;

		if (lim > MULTIPART_MAX_HEADERS)
			lim = MULTIPART_MAX_HEADERS;
		hdr_end = find_bytes(buf + pos, lim, "\r\n\r\n", 4);
		if (hdr_end == NULL)
			return -1;
		hdr_end += 2;			/* at the CRLF of the empty line */
	}
	line = buf + pos;
	while (line < hdr_end)
	{
		const char *eol = find_bytes(line, hdr_end - line + 2, "\r\n", 2);
		const char *colon;
		const char *v;

		if (eol == NULL)
			return -1;
		colon = memchr(line, ':', eol - line);
		if (colon == NULL || colon == line)
			return -1;
		v = colon + 1;
		if (colon - line == 19 && ci_eq(line, "Content-Disposition", 19))
		{
			if (parse_disposition(v, eol, part) != 0)
				return -1;
		}
		else if (colon - line == 12 && ci_eq(line, "Content-Type", 12))
		{
			const char *e = eol;

			while (v < e && (*v == ' ' || *v == '\t'))
				v++;
			while (e > v && (e[-1] == ' ' || e[-1] == '\t'))
				e--;
			part->content_type = v;
			part->content_type_len = e - v;
		}
		line = eol + 2;
	}
	pos = (hdr_end - buf) + 2;

	/* the body runs to the next delimiter */
	d = find_bytes(buf + pos, len - pos, it->delim, it->delim_len);
	if (d == NULL)
		return -1;
	part->data = buf + pos;
	part->data_len = d - (buf + pos);
	it->pos = (d - buf) + it->delim_len;
	return 1;
}
