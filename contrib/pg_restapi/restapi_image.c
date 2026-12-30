/*-------------------------------------------------------------------------
 *
 * restapi_image.c
 *	  Storage API image transformations ("render/image"):
 *	  parameters, settings, output format choice and a small cache of
 *	  results.  Access control and routing stay in restapi_storage.c; the
 *	  codecs and resampling are in restapi_image_codec.c.
 *
 *	  Parameters (query string, or the "transform" object of
 *	  createSignedUrl): width, height (1..RESTAPI_IMAGE_MAX_DIMENSION),
 *	  resize (cover | contain | fill, default cover), quality (20..100,
 *	  default 80), format (origin; also webp, jpeg, png).  Without format
 *	  the result is WebP when the client's Accept header lists image/webp,
 *	  else the source format.
 *
 *	  Cache: results keyed by (database, object id, object version,
 *	  canonical parameters, WebP accepted), least recently used out, at
 *	  most pg_restapi.storage_image_cache_size bytes.  Object versions
 *	  change on every write, so entries never go stale; lookups happen
 *	  only after the request passed the object's access checks.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_image.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "lib/ilist.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/numeric.h"

#include "restapi_image.h"
#include "restapi_image_codec.h"

/* ----------------------------------------------------------------
 * Settings
 * ---------------------------------------------------------------- */

static bool image_enabled = true;
static int	image_max_megapixels = 25;
static int	image_max_source_kb = 25 * 1024;
static int	image_cache_kb = 16 * 1024;

void
restapi_image_define_gucs(void)
{
	DefineCustomBoolVariable("pg_restapi.storage_image_transformation",
							 "Enable Storage API image transformations (render/image, transform options).",
							 "Only JPEG, PNG and WebP are read and written.",
							 &image_enabled,
							 true,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.storage_image_max_megapixels",
							"Largest source image (width x height, in megapixels) that is transformed.",
							"Checked from the image header before decoding; the decoded image "
							"takes 4 bytes per pixel of memory.",
							&image_max_megapixels,
							25,
							1,
							110,
							PGC_SIGHUP,
							0,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.storage_image_max_source_size",
							"Largest stored object that is transformed.",
							NULL,
							&image_max_source_kb,
							25 * 1024,
							1,
							100 * 1024,
							PGC_SIGHUP,
							GUC_UNIT_KB,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.storage_image_cache_size",
							"Memory for cached image transformation results; 0 disables the cache.",
							NULL,
							&image_cache_kb,
							16 * 1024,
							0,
							1024 * 1024,
							PGC_SIGHUP,
							GUC_UNIT_KB,
							NULL, NULL, NULL);
}

const char *
restapi_image_unavailable(void)
{
	if (!img_format_available(IMG_FMT_JPEG) && !img_format_available(IMG_FMT_PNG) &&
		!img_format_available(IMG_FMT_WEBP))
		return "Image transformations are not available: this server was built without "
			"libjpeg, libpng and libwebp";
	if (!image_enabled)
		return "Image transformations are disabled (pg_restapi.storage_image_transformation)";
	return NULL;
}

int64
restapi_image_max_source_bytes(void)
{
	return (int64) image_max_source_kb * 1024;
}

/* ----------------------------------------------------------------
 * Parameters
 * ---------------------------------------------------------------- */

/* strict decimal integer in [lo, hi]; false if not one */
static bool
img_parse_int(const char *s, int lo, int hi, int *out)
{
	int64		v = 0;
	int			n = 0;

	if (s == NULL || *s == '\0')
		return false;
	for (; *s; s++)
	{
		if (*s < '0' || *s > '9' || ++n > 9)
			return false;
		v = v * 10 + (*s - '0');
	}
	if (v < lo || v > hi)
		return false;
	*out = (int) v;
	return true;
}

const char *
restapi_image_parse(RestApiImageTransform *t, const char *width, const char *height,
					const char *resize, const char *quality, const char *format)
{
	memset(t, 0, sizeof(*t));
	t->resize = IMG_RESIZE_COVER;
	if (width && !img_parse_int(width, 1, RESTAPI_IMAGE_MAX_DIMENSION, &t->width))
		return psprintf("width must be an integer from 1 to %d", RESTAPI_IMAGE_MAX_DIMENSION);
	if (height && !img_parse_int(height, 1, RESTAPI_IMAGE_MAX_DIMENSION, &t->height))
		return psprintf("height must be an integer from 1 to %d", RESTAPI_IMAGE_MAX_DIMENSION);
	if (quality && !img_parse_int(quality, 20, 100, &t->quality))
		return "quality must be an integer from 20 to 100";
	if (resize)
	{
		if (strcmp(resize, "cover") == 0)
			t->resize = IMG_RESIZE_COVER;
		else if (strcmp(resize, "contain") == 0)
			t->resize = IMG_RESIZE_CONTAIN;
		else if (strcmp(resize, "fill") == 0)
			t->resize = IMG_RESIZE_FILL;
		else
			return "resize must be cover, contain or fill";
	}
	if (format)
	{
		if (strcmp(format, "origin") == 0)
			t->format = RESTAPI_IMG_FORMAT_ORIGIN;
		else if (strcmp(format, "webp") == 0)
			t->format = RESTAPI_IMG_FORMAT_WEBP;
		else if (strcmp(format, "jpeg") == 0 || strcmp(format, "jpg") == 0)
			t->format = RESTAPI_IMG_FORMAT_JPEG;
		else if (strcmp(format, "png") == 0)
			t->format = RESTAPI_IMG_FORMAT_PNG;
		else if (pg_strcasecmp(format, "avif") == 0 || pg_strcasecmp(format, "heic") == 0 ||
				 pg_strcasecmp(format, "heif") == 0 || pg_strcasecmp(format, "jxl") == 0)
			return "this server writes only royalty-free image formats: format must be "
				"origin, webp, jpeg or png";
		else
			return "format must be origin (or webp, jpeg, png)";
	}
	return NULL;
}

/* The createSignedUrl "transform" object. */
const char *
restapi_image_parse_jsonb(RestApiImageTransform *t, Jsonb *jb)
{
	static const char *const keys[] = {"width", "height", "resize", "quality", "format"};
	char	   *vals[lengthof(keys)] = {0};
	JsonbIterator *it;
	JsonbValue	v;
	JsonbIteratorToken tok;
	int			cur = -1;

	if (jb == NULL || !JB_ROOT_IS_OBJECT(jb))
		return "transform must be an object";
	it = JsonbIteratorInit(&jb->root);
	while ((tok = JsonbIteratorNext(&it, &v, true)) != WJB_DONE)
	{
		if (tok == WJB_KEY)
		{
			char	   *k = pnstrdup(v.val.string.val, v.val.string.len);

			cur = -1;
			for (int i = 0; i < (int) lengthof(keys); i++)
				if (strcmp(k, keys[i]) == 0)
					cur = i;
			if (cur < 0)
				return psprintf("unknown transform option \"%s\"", k);
		}
		else if (tok == WJB_VALUE)
		{
			if (v.type == jbvNumeric)
				vals[cur] = DatumGetCString(DirectFunctionCall1(numeric_out,
																NumericGetDatum(v.val.numeric)));
			else if (v.type == jbvString)
				vals[cur] = pnstrdup(v.val.string.val, v.val.string.len);
			else if (v.type == jbvNull)
				vals[cur] = NULL;
			else
				return psprintf("transform option \"%s\" has an invalid value", keys[cur]);
		}
	}
	return restapi_image_parse(t, vals[0], vals[1], vals[2], vals[3], vals[4]);
}

static const char *const resize_names[] = {"cover", "contain", "fill"};
static const char *const format_names[] = {NULL, "origin", "webp", "jpeg", "png"};

char *
restapi_image_canonical(const RestApiImageTransform *t)
{
	StringInfoData b;

	initStringInfo(&b);
	if (t->width)
		appendStringInfo(&b, "width=%d&", t->width);
	if (t->height)
		appendStringInfo(&b, "height=%d&", t->height);
	appendStringInfo(&b, "resize=%s", resize_names[t->resize]);
	if (t->quality)
		appendStringInfo(&b, "&quality=%d", t->quality);
	if (t->format)
		appendStringInfo(&b, "&format=%s", format_names[t->format]);
	return b.data;
}

/* Parse what restapi_image_canonical wrote (a signed token claim). */
const char *
restapi_image_parse_canonical(RestApiImageTransform *t, const char *s)
{
	static const char *const keys[] = {"width", "height", "resize", "quality", "format"};
	char	   *vals[lengthof(keys)] = {0};
	char	   *kv = pstrdup(s);

	while (kv && *kv)
	{
		char	   *amp = strchr(kv, '&');
		char	   *eq;
		int			i;

		if (amp)
			*amp = '\0';
		eq = strchr(kv, '=');
		if (eq == NULL)
			return "invalid transformation";
		*eq = '\0';
		for (i = 0; i < (int) lengthof(keys); i++)
			if (strcmp(kv, keys[i]) == 0)
				break;
		if (i == (int) lengthof(keys))
			return "invalid transformation";
		vals[i] = eq + 1;
		kv = amp ? amp + 1 : NULL;
	}
	return restapi_image_parse(t, vals[0], vals[1], vals[2], vals[3], vals[4]);
}

/* Does the Accept header list image/webp (with q > 0)? */
static bool
accepts_webp(const char *accept)
{
	const char *p = accept;

	while (p && (p = strstr(p, "image/webp")) != NULL)
	{
		const char *q = p + strlen("image/webp");
		bool		zero = false;

		/* parameters up to the next comma */
		while (*q && *q != ',')
		{
			if (*q == ';')
			{
				q++;
				while (*q == ' ' || *q == '\t')
					q++;
				if ((q[0] == 'q' || q[0] == 'Q') && q[1] == '=')
				{
					char	   *end;
					double		v = strtod(q + 2, &end);

					zero = (end != q + 2 && v <= 0);
				}
				continue;
			}
			q++;
		}
		if ((p == accept || p[-1] == ',' || p[-1] == ' ' || p[-1] == '\t') && !zero)
			return true;
		p = q;
	}
	return false;
}

/* codec output format for t, or 0 = the source's */
static int
output_format(const RestApiImageTransform *t, bool webp_ok)
{
	switch (t->format)
	{
		case RESTAPI_IMG_FORMAT_WEBP:
			return IMG_FMT_WEBP;
		case RESTAPI_IMG_FORMAT_JPEG:
			return IMG_FMT_JPEG;
		case RESTAPI_IMG_FORMAT_PNG:
			return IMG_FMT_PNG;
		case RESTAPI_IMG_FORMAT_ORIGIN:
			return 0;
		default:
			return (webp_ok && img_format_available(IMG_FMT_WEBP)) ? IMG_FMT_WEBP : 0;
	}
}

/* ----------------------------------------------------------------
 * Result cache (process-local, in the HTTP worker)
 * ---------------------------------------------------------------- */

typedef struct CacheEntry
{
	dlist_node	node;			/* most recently used first */
	char	   *key;
	char	   *data;
	size_t		len;
	const char *content_type;	/* static string */
	size_t		cost;
} CacheEntry;

static MemoryContext cache_cxt = NULL;
static dlist_head cache_lru = DLIST_STATIC_INIT(cache_lru);
static size_t cache_bytes = 0;

static size_t
cache_limit(void)
{
	return (size_t) image_cache_kb * 1024;
}

static void
cache_evict(size_t limit)
{
	while (cache_bytes > limit && !dlist_is_empty(&cache_lru))
	{
		CacheEntry *e = dlist_container(CacheEntry, node, dlist_tail_node(&cache_lru));

		dlist_delete(&e->node);
		cache_bytes -= e->cost;
		pfree(e->key);
		pfree(e->data);
		pfree(e);
	}
}

static char *
cache_key(const char *object_key, const RestApiImageTransform *t, bool webp_ok)
{
	return psprintf("%s|%s|%c", object_key, restapi_image_canonical(t), webp_ok ? 'w' : '-');
}

bool
restapi_image_lookup(const char *object_key, const RestApiImageTransform *t,
					 const char *accept, RestApiImageResult *res)
{
	char	   *key;
	dlist_iter	it;

	memset(res, 0, sizeof(*res));
	cache_evict(cache_limit());
	if (cache_limit() == 0 || dlist_is_empty(&cache_lru))
		return false;
	key = cache_key(object_key, t, accepts_webp(accept));
	dlist_foreach(it, &cache_lru)
	{
		CacheEntry *e = dlist_container(CacheEntry, node, it.cur);

		if (strcmp(e->key, key) == 0)
		{
			dlist_move_head(&cache_lru, &e->node);
			res->status = 200;
			res->data = palloc(e->len + 1);
			memcpy(res->data, e->data, e->len);
			res->len = e->len;
			res->content_type = e->content_type;
			return true;
		}
	}
	return false;
}

static void
cache_store(const char *key, const RestApiImageResult *res)
{
	size_t		cost = res->len + strlen(key) + sizeof(CacheEntry) + 64;
	CacheEntry *e;

	if (cost > cache_limit() / 4)
		return;
	if (cache_cxt == NULL)
		cache_cxt = AllocSetContextCreate(TopMemoryContext, "pg_restapi image cache",
										  ALLOCSET_DEFAULT_SIZES);
	cache_evict(cache_limit() - cost);
	e = MemoryContextAlloc(cache_cxt, sizeof(CacheEntry));
	e->key = MemoryContextStrdup(cache_cxt, key);
	e->data = MemoryContextAlloc(cache_cxt, res->len);
	memcpy(e->data, res->data, res->len);
	e->len = res->len;
	e->content_type = res->content_type;
	e->cost = cost;
	dlist_push_head(&cache_lru, &e->node);
	cache_bytes += cost;
}

/* ----------------------------------------------------------------
 * Rendering
 * ---------------------------------------------------------------- */

void
restapi_image_render(const char *object_key, const char *src, size_t len,
					 const RestApiImageTransform *t, const char *accept,
					 RestApiImageResult *res)
{
	bool		webp_ok = accepts_webp(accept);
	ImgRequest	rq;
	ImgResult	ir;

	memset(res, 0, sizeof(*res));
	memset(&rq, 0, sizeof(rq));
	rq.width = t->width;
	rq.height = t->height;
	rq.resize = t->resize;
	rq.quality = t->quality ? t->quality : RESTAPI_IMAGE_DEFAULT_QUALITY;
	rq.out_format = output_format(t, webp_ok);
	rq.max_dim = RESTAPI_IMAGE_MAX_DIMENSION;
	rq.max_pixels = (int64) image_max_megapixels * 1000000;

	img_transform((const unsigned char *) src, len, &rq, &ir);
	res->status = ir.status;
	if (ir.status != 200)
	{
		res->code = ir.code;
		res->message = pstrdup(ir.message);
		img_result_free(&ir);
		return;
	}
	/* ir.data is palloc'd in the current context */
	res->data = (char *) ir.data;
	res->len = ir.len;
	res->content_type = img_format_mime(ir.format);
	if (cache_limit() > 0)
		cache_store(cache_key(object_key, t, webp_ok), res);
}
