/* test extension for pg_install: plain, composite-returning and composite-taking functions */
#include "postgres.h"
#include "access/htup_details.h"
#include "fmgr.h"
#include "funcapi.h"
#include "utils/builtins.h"

PG_MODULE_MAGIC_EXT(.name = "pi_hello", .version = "1.0");

PG_FUNCTION_INFO_V1(pi_hello);
Datum
pi_hello(PG_FUNCTION_ARGS)
{
	char	   *who = text_to_cstring(PG_GETARG_TEXT_PP(0));

	PG_RETURN_TEXT_P(cstring_to_text(psprintf("hello, %s (built for %d)", who, PG_VERSION_NUM / 10000)));
}

PG_FUNCTION_INFO_V1(pi_pair);
Datum
pi_pair(PG_FUNCTION_ARGS)
{
	TupleDesc	td;
	Datum		v[2];
	bool		n[2] = {false, false};

	if (get_call_result_type(fcinfo, NULL, &td) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "pi_pair must return a composite");
	td = BlessTupleDesc(td);
	v[0] = Int32GetDatum(PG_GETARG_INT32(0));
	v[1] = CStringGetTextDatum("pair");
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(td, v, n)));
}

PG_FUNCTION_INFO_V1(pi_first);
Datum
pi_first(PG_FUNCTION_ARGS)
{
	HeapTupleHeader h = PG_GETARG_HEAPTUPLEHEADER(0);
	bool		isnull;
	Datum		d = GetAttributeByNum(h, 1, &isnull);

	if (isnull)
		PG_RETURN_NULL();
	PG_RETURN_DATUM(d);
}
