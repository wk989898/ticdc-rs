"""Check the TiDB metadata used for shared column schemas in each kernel."""

from datetime import datetime, timedelta, timezone
import json
import re


# Reviewed against pingcap/ticdc's tidb_shared_schema_guard at b1dd8a21a.
# Review the decoder and shared column schema equality before accepting changes.
MODEL = "github.com/pingcap/tidb/pkg/meta/model."
EXPECTED = {
    MODEL + "TableInfo": """
        ID Name Charset Collate Columns Indices Constraints ForeignKeys State
        PKIsHandle IsCommonHandle CommonHandleVersion Comment AutoIncID AutoIncIDExtra
        AutoIDCache AutoRandID MaxColumnID MaxIndexID MaxForeignKeyID MaxConstraintID
        UpdateTS AutoIDSchemaID ShardRowIDBits MaxShardRowIDBits AutoRandomBits
        AutoRandomRangeBits PreSplitRegions TableSplitPolicy Partition Compression
        View Sequence Lock Version TiFlashReplica IsColumnar TempTableType TableCacheStatusType
        PlacementPolicyRef StatsOptions ExchangePartitionInfo TTLInfo IsActiveActive
        SoftdeleteInfo Affinity Revision DBID MaterializedViewBase MaterializedView
        MaterializedViewShadow MaterializedViewLog EngineAttribute StorageClassTier
        StorageClassTransitions Mode
    """.split(),
    MODEL + "ColumnInfo": """
        ID Name Offset OriginDefaultValue OriginDefaultValueBit DefaultValue DefaultValueBit
        DefaultIsExpr GeneratedExprString GeneratedStored Dependences FieldType ChangingFieldType
        State Comment Hidden ChangeStateInfo Version HasSRID SRID
    """.split(),
    MODEL + "IndexInfo": """
        ID Name Table Columns State BackfillState Comment Tp Unique Primary Invisible Global
        MVIndex VectorInfo InvertedInfo FullTextInfo ConditionExprString AffectColumn
        RegionSplitPolicy GlobalIndexVersion
    """.split(),
    MODEL + "IndexColumn": "Name Offset Length UseChangingType".split(),
    "github.com/pingcap/tidb/pkg/parser/types.FieldType":
        "tp flag flen decimal charset collate elems elemsIsBinaryLit array subtype".split(),
}


def build_commit(version, kernel):
    if f"Kernel Type: {kernel}" not in version.splitlines():
        raise ValueError(f"expected a {kernel} TiDB binary")
    match = re.search(r"^Git Commit Hash: ([0-9a-fA-F]{40})$", version, re.MULTILINE)
    if not match:
        raise ValueError("missing or invalid TiDB Git commit hash")
    return match[1]


def compare_master(case, commit):
    # Exact matches need no history and don't consume GitHub's shared API quota.
    tip = case.result("timeout", "30", "git", "ls-remote", "--exit-code", "--heads",
                      "https://github.com/pingcap/tidb.git", "refs/heads/master")
    if tip.returncode == 0 and tip.stdout.split() == [commit, "refs/heads/master"]:
        print("Verified exact TiDB master commit with git ls-remote", flush=True)
        return {"status": "identical"}
    return json.loads(case.call(
        "curl", "-fsSL", "--retry", "3", "--max-time", "30",
        f"https://api.github.com/repos/pingcap/tidb/compare/{commit}...master?per_page=1",
        capture=True,
    ))


def check_freshness(comparison, now):
    # A quiet master stays valid regardless of the build's own timestamp.
    if comparison["status"] == "identical":
        return
    if comparison["status"] != "ahead":
        raise ValueError(f"unexpected TiDB comparison status {comparison['status']}")
    first = datetime.fromisoformat(comparison["commits"][0]["commit"]["committer"]["date"])
    if now - first > timedelta(days=1):
        raise ValueError(f"TiDB binary is outdated, first missing commit at {first}")
    return first


def read_fields(binary):
    from elftools.elf.elffile import ELFFile

    def name(entry):
        attr = entry.attributes.get("DW_AT_name")
        return attr.value.decode() if attr else ""

    found = {}
    with binary.open("rb") as stream:
        elf = ELFFile(stream)
        if not elf.has_dwarf_info(strict=True):
            raise ValueError(f"{binary} has no DWARF information, use an unstripped TiDB build")
        dwarf = elf.get_dwarf_info(relocate_dwarf_sections=False)
        for unit in dwarf.iter_CUs():
            for entry in unit.get_top_DIE().iter_children():
                if entry.tag != "DW_TAG_structure_type" or not entry.has_children:
                    continue
                struct = name(entry)
                if struct not in EXPECTED or struct in found:
                    continue
                fields = [name(member) for member in entry.iter_children() if member.tag == "DW_TAG_member"]
                if not all(fields):
                    raise ValueError(f"unnamed DWARF member in {struct}")
                found[struct] = fields
                if found.keys() == EXPECTED.keys():
                    return found
    return found


def check_fields(actual):
    errors = []
    for struct, fields in EXPECTED.items():
        if struct not in actual:
            errors.append(f"missing DWARF struct {struct}")
            continue
        missing = set(fields) - set(actual[struct])
        extra = set(actual[struct]) - set(fields)
        if missing or extra:
            errors.append(f"{struct} changed, missing={sorted(missing)}, extra={sorted(extra)}")
    if errors:
        raise AssertionError("\n".join(errors + ["Review the impact on shared column schemas."]))


def main():
    from harness import Case

    case = Case(__file__)
    kernel = "Next Generation" if case.env["NEXT_GEN"] == "1" else "Classic"
    binary = case.cwd / "bin/tidb-server"
    version = case.call(binary, "-V", capture=True)
    commit = build_commit(version, kernel)
    print(f"Checking {kernel} TiDB at {commit}", flush=True)
    comparison = compare_master(case, commit)
    first = check_freshness(comparison, datetime.now(timezone.utc))
    print(f"TiDB comparison {comparison['status']}, first missing commit {first}", flush=True)
    actual = read_fields(binary)
    check_fields(actual)
    for struct, fields in actual.items():
        print(f"Matched {struct} ({len(fields)} fields)", flush=True)
    case.success()


if __name__ == "__main__":
    main()
