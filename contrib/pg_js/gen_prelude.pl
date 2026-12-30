#!/usr/bin/perl
#
# gen_prelude.pl
#	  Embed pg_js_prelude.js as a C string constant.
#
# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
#
# contrib/pg_js/gen_prelude.pl

use strict;
use warnings;

my ($in, $out) = @ARGV;
die "usage: $0 input.js output.h\n" unless defined $out;

open(my $ifh, '<:raw', $in) or die "could not open $in: $!\n";
my $src = do { local $/; <$ifh> };
close($ifh);

open(my $ofh, '>:raw', $out) or die "could not open $out: $!\n";
print $ofh "/* generated from pg_js_prelude.js by gen_prelude.pl; do not edit */\n";
print $ofh "static const char pgjs_prelude_src[] =\n";
foreach my $line (split /\n/, $src, -1)
{
	$line =~ s/\\/\\\\/g;
	$line =~ s/"/\\"/g;
	$line =~ s/\t/\\t/g;
	$line =~ s/\r//g;
	# keep non-ASCII bytes intact as octal escapes
	$line =~ s/([\x80-\xff])/sprintf("\\%03o", ord($1))/ge;
	print $ofh "\"$line\\n\"\n";
}
print $ofh ";\n";
close($ofh);
