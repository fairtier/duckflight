#!/bin/sh
# Prints the CGO_LDFLAGS that link DuckDB without its tpch and tpcds extensions.
# Use it with the duckdb_use_static_lib build tag:
#
#   export CGO_LDFLAGS="$(internal/duckdblink/link.sh "$HOME/.cache/duckflight-link")"
#   go build -tags "duckdb_arrow duckdb_use_static_lib" ./cmd/server
#
# The archives are the official ones duckdb-go-bindings links by default, read
# from the go.duckdb.org/libduckdb/<platform> module that go.sum pins. Only the
# extension loader is ours: upstream's, without the two TPC lines, compiled into
# OUTDIR. The flags are upstream's own, without the two TPC archives. Why: see
# doc.go. Run from the repository root.
set -eu

out="${1:?usage: link.sh OUTDIR}"
here="$(cd "$(dirname "$0")" && pwd)"

goos="$(go env GOOS)"
goarch="$(go env GOARCH)"
if [ "${goos}" != linux ]; then
	echo "link.sh: only linux is supported, not ${goos}; build without duckdb_use_static_lib there" >&2
	exit 1
fi

# Not `go list -m`: that reports no directory until the module is downloaded.
mod="go.duckdb.org/libduckdb/${goos}-${goarch}"
dir="$(go mod download -json "${mod}" | sed -n 's/^[[:space:]]*"Dir": "\(.*\)",*$/\1/p')"
if [ -z "${dir}" ] || [ ! -f "${dir}/prebuilt.go" ]; then
	echo "link.sh: cannot find ${mod} in the module cache" >&2
	exit 1
fi

flags="$(sed -n 's/^#cgo LDFLAGS: //p' "${dir}/prebuilt.go")"
# Each flag must be there to be taken out, so a change upstream stops the build
# here instead of linking something nobody looked at.
for f in -ltpch_extension -ltpcds_extension '-L${SRCDIR}' -lduckdb_static; do
	case " ${flags} " in
	*" ${f} "*) ;;
	*)
		echo "link.sh: ${dir}/prebuilt.go no longer has ${f} in its LDFLAGS: '${flags}'" >&2
		exit 1
		;;
	esac
done
kept=""
for f in ${flags}; do
	case "${f}" in
	-ltpch_extension | -ltpcds_extension | '-L${SRCDIR}') ;;
	*) kept="${kept} ${f}" ;;
	esac
done

mkdir -p "${out}"
out="$(cd "${out}" && pwd)"
${CC:-cc} -c -O2 -I"${dir}" -o "${out}/static_extension_loader.o" "${here}/loader/static_extension_loader.c"
rm -f "${out}/libduckdb_static_extension_loader.a"
${AR:-ar} rcs "${out}/libduckdb_static_extension_loader.a" "${out}/static_extension_loader.o"

# The loader goes first: it is what references the extensions' describe
# functions, and the linker only takes from an archive what is already needed.
echo "-L${out} -L${dir} -lduckdb_static_extension_loader${kept}"
