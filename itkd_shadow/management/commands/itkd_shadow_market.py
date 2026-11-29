"""Full-universe, bounded, sharded ITKD shadow runner.

The market universe is sourced directly from
utils.symbol_sector.SECTOR_SYMBOL_DATA. All sector records are included except
Debentures and Mutual Funds. P1/P2/P3 and broker-stock EDGE are evaluated
across this universe. P4 remains restricted to the configured <=16-symbol
cohort, kept together in shard 00. Each shard commits to its own SQLite journal.
"""
import hashlib
import json
import os
import re
import time
from datetime import date
from pathlib import Path

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError

from itkd_shadow.market import assign_market_shards
from itkd_shadow.state import Journal, canon


UNIVERSE_BASIS = (
    'utils.symbol_sector.SECTOR_SYMBOL_DATA; '
    'all sectors except Debentures and Mutual Funds'
)
EXCLUDED_SECTOR_NAMES = {
    # Canonical spellings plus the misspelling currently reported by the
    # deployed SECTOR_SYMBOL_DATA ('Debuntures').
    'debenture', 'debentures', 'debunture', 'debuntures',
    'deventure', 'deventures',
    'mutual fund', 'mutual funds',
}
SYMBOL_RE = re.compile(r'^[A-Z0-9][A-Z0-9./_-]*$')


def _atomic_json(path, value):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(value, indent=2, sort_keys=True, default=str))
    os.replace(tmp, path)


def _normalise_sector_name(value):
    if not isinstance(value, str):
        return ''
    return re.sub(r'[^a-z0-9]+', ' ', value.casefold()).strip()


def _sector_symbol_universe():
    """Return the exact Laganisutra sector-map universe and audit details.

    The uploaded mapping has records with `sector_description` and `symbols`.
    Every sector is included except Debentures and Mutual Funds. Symbols are
    normalized to uppercase and deduplicated. Malformed records fail closed.
    """
    try:
        from utils.symbol_sector import SECTOR_SYMBOL_DATA
    except Exception as exc:
        raise ValueError(
            'Cannot import utils.symbol_sector.SECTOR_SYMBOL_DATA; '
            'ensure the Laganisutra utils package is available on Django PYTHONPATH'
        ) from exc

    if not isinstance(SECTOR_SYMBOL_DATA, (list, tuple)):
        raise ValueError('SECTOR_SYMBOL_DATA must be a list or tuple of sector records')

    symbols = set()
    included_sector_counts = {}
    excluded_sector_counts = {}
    included_sector_names = []
    excluded_sector_names = []

    for index, record in enumerate(SECTOR_SYMBOL_DATA):
        if not isinstance(record, dict):
            raise ValueError(f'SECTOR_SYMBOL_DATA record {index} is not a dictionary')

        description = record.get('sector_description')
        if not isinstance(description, str) or not description.strip():
            raise ValueError(
                f'SECTOR_SYMBOL_DATA record {index} has no valid sector_description'
            )

        raw_symbols = record.get('symbols')
        if not isinstance(raw_symbols, (list, tuple, set)):
            raise ValueError(
                f'SECTOR_SYMBOL_DATA sector {description!r} has no symbols list'
            )

        sector_name = description.strip()
        normalized_name = _normalise_sector_name(sector_name)
        is_excluded = normalized_name in EXCLUDED_SECTOR_NAMES
        sector_symbols = set()

        for raw_symbol in raw_symbols:
            if isinstance(raw_symbol, bytes):
                try:
                    raw_symbol = raw_symbol.decode('utf-8')
                except UnicodeDecodeError as exc:
                    raise ValueError(
                        f'Invalid non-UTF8 symbol in sector {sector_name!r}'
                    ) from exc
            if not isinstance(raw_symbol, str):
                raise ValueError(
                    f'Invalid symbol {raw_symbol!r} in sector {sector_name!r}'
                )
            symbol = raw_symbol.strip().upper()
            if not symbol or len(symbol) > 32 or not SYMBOL_RE.fullmatch(symbol):
                raise ValueError(
                    f'Invalid symbol {raw_symbol!r} in sector {sector_name!r}'
                )
            sector_symbols.add(symbol)

        if is_excluded:
            excluded_sector_names.append(sector_name)
            excluded_sector_counts[sector_name] = len(sector_symbols)
        else:
            included_sector_names.append(sector_name)
            included_sector_counts[sector_name] = len(sector_symbols)
            symbols.update(sector_symbols)

    universe = sorted(symbols)
    if not universe:
        raise ValueError('SECTOR_SYMBOL_DATA produced an empty eligible universe')

    details = {
        'universe_basis': UNIVERSE_BASIS,
        'universe_exclusions': ['Debentures', 'Mutual Funds'],
        'included_sectors': sorted(included_sector_names),
        'excluded_sectors': sorted(excluded_sector_names),
        'included_sector_symbol_counts': dict(sorted(included_sector_counts.items())),
        'excluded_sector_symbol_counts': dict(sorted(excluded_sector_counts.items())),
        'source_sector_record_count': len(SECTOR_SYMBOL_DATA),
        'included_sector_count': len(included_sector_names),
        'excluded_sector_count': len(excluded_sector_names),
        'excluded_symbol_count_before_deduplication': sum(excluded_sector_counts.values()),
    }
    return universe, details


def _scope(cfg, symbols, p4, universe_hash):
    return {
        'symbols': list(symbols),
        'p4_symbols': list(p4),
        'universe_basis': UNIVERSE_BASIS,
        'universe_sha256': universe_hash,
        'mysql_alias': cfg['mysql_alias'],
        'clickhouse_table': cfg.get('clickhouse_table', 'floorsheet_data'),
        'raw_model': cfg.get('raw_model', 'livedata.DaywiseLiveData'),
        'adjusted_model': cfg.get('adjusted_model', 'livedata.DaywiseAdjusted'),
        'eps_model': cfg.get('eps_model', 'fundamentals.SymbolFundamentalDataAll'),
        'raw_date_mode': cfg.get('raw_date_mode', 'iso'),
        'adjusted_date_mode': cfg.get('adjusted_date_mode', 'epoch'),
        'rule_version': 'research-unified-modeled-v1',
        'market_shard_count': int(cfg.get('market_shard_count', 32)),
        'max_symbols_per_shard': int(cfg.get('market_max_symbols_per_shard', 64)),
    }


class Command(BaseCommand):
    help = 'Run ITKD over SECTOR_SYMBOL_DATA, excluding Debentures and Mutual Funds'
    requires_system_checks = []
    requires_migrations_checks = False

    def add_arguments(self, parser):
        parser.add_argument('--start', required=True)
        parser.add_argument('--end', required=True)
        parser.add_argument('--state-root')
        parser.add_argument('--p4-symbols', nargs='+')
        parser.add_argument('--shard-count', type=int)
        parser.add_argument('--max-symbols-per-shard', type=int, default=64)
        parser.add_argument('--max-universe-symbols', type=int)
        parser.add_argument('--verify', action='store_true')
        parser.add_argument('--accept-removals', action='store_true')
        mode = parser.add_mutually_exclusive_group(required=True)
        mode.add_argument('--plan', action='store_true', help='Build sector-derived universe and print shard plan only')
        mode.add_argument('--execute', action='store_true', help='Execute all nonempty shards')

    def handle(self, *args, **opts):
        try:
            return self.run_market(opts)
        except Exception as exc:
            raise CommandError(str(exc)) from exc

    def run_market(self, o):
        start = date.fromisoformat(o['start'])
        end = date.fromisoformat(o['end'])
        if end < start or (end - start).days > 30:
            raise ValueError('Use an ordered range of at most 31 calendar dates per invocation')

        cfg = dict(getattr(settings, 'ITKD_SHADOW', {}))
        cfg.setdefault('mysql_alias', 'default')

        shard_count = int(o['shard_count'] or cfg.get('market_shard_count', 32))
        max_per_shard = int(o['max_symbols_per_shard'])
        if not 2 <= shard_count <= 256:
            raise ValueError('shard_count must be between 2 and 256')
        if not 1 <= max_per_shard <= 64:
            raise ValueError('max_symbols_per_shard must be between 1 and 64')
        cfg['market_shard_count'] = shard_count
        cfg['market_max_symbols_per_shard'] = max_per_shard

        max_universe = int(
            o['max_universe_symbols'] or cfg.get('max_universe_symbols', 1000)
        )
        if not 1 <= max_universe <= 10000:
            raise ValueError('max_universe_symbols must be between 1 and 10000')

        # This is deliberately the only universe source. No OHLCV fallback and
        # no operator CSV can silently widen or replace the sector-map universe.
        universe, universe_details = _sector_symbol_universe()
        if len(universe) > max_universe:
            raise ValueError(
                f'SECTOR_SYMBOL_DATA contains {len(universe)} eligible symbols, '
                f'exceeding max_universe_symbols={max_universe}'
            )

        p4 = sorted({str(s).strip().upper() for s in (
            o['p4_symbols'] or cfg.get('p4_symbols', [])
        ) if str(s).strip()})
        if len(p4) > 16:
            raise ValueError('Current P4 evaluator supports at most 16 configured symbols')
        missing_p4 = sorted(set(p4) - set(universe))
        if missing_p4:
            raise ValueError(
                'Configured P4 symbols are not in the sector-derived eligible universe: '
                + ', '.join(missing_p4)
            )

        shards = assign_market_shards(
            universe, p4, shard_count=shard_count,
            max_symbols_per_shard=max_per_shard,
        )
        universe_hash = hashlib.sha256('\n'.join(universe).encode('utf-8')).hexdigest()

        # The source adapter receives the sector-derived universe directly.
        cfg['symbols'] = list(universe)
        from itkd_shadow.sources import Sources
        src = Sources(cfg)
        manifest_path = None
        manifest = None
        try:
            preflight = src.preflight()
            plan = {
                'status': 'plan_only' if o['plan'] else 'ready_to_execute',
                **universe_details,
                'symbol_count': len(universe),
                'universe_sha256': universe_hash,
                'shard_count_configured': shard_count,
                'nonempty_shards': len(shards),
                'max_symbols_per_shard': max_per_shard,
                'p4_symbols': p4,
                'p4_scope': 'configured cohort only; maximum 16 symbols; not all-market pairwise P4',
                'symbols_by_shard': [
                    {
                        'shard': idx,
                        'symbol_count': len(members),
                        'p4_symbols': list(cohort),
                        'symbols': list(members),
                    }
                    for idx, members, cohort in shards
                ],
                'preflight': preflight,
            }
            if o['plan']:
                self.stdout.write(json.dumps(plan, indent=2, sort_keys=True))
                return

            default_root = str(cfg.get('state_dir', 'itkd_shadow_outputs')) + '_sector_equities'
            root = Path(o['state_root'] or default_root).resolve()
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            try:
                root.chmod(0o700)
            except OSError:
                pass
            manifest_path = root / 'market_manifest.json'

            if manifest_path.exists():
                old = json.loads(manifest_path.read_text())
                if old.get('shard_count_configured') != shard_count:
                    raise ValueError(
                        'Existing market root pins a different shard count; use the original count or a new state root'
                    )
                if old.get('p4_symbols', []) != p4:
                    raise ValueError(
                        'Existing market root pins a different P4 cohort; use the original cohort or a new state root'
                    )
                if old.get('max_symbols_per_shard') != max_per_shard:
                    raise ValueError(
                        'Existing market root pins a different per-shard symbol cap; use the original cap or a new state root'
                    )
                if old.get('universe_basis') != UNIVERSE_BASIS:
                    raise ValueError(
                        'Existing market root pins a different universe source; use a new state root'
                    )
                if old.get('universe_sha256') != universe_hash:
                    raise ValueError(
                        'Existing market root pins different sector symbols; use a new state root'
                    )

            manifest = {
                'status': 'running',
                'start': str(start),
                'end': str(end),
                **universe_details,
                'symbols': universe,
                'symbol_count': len(universe),
                'universe_sha256': universe_hash,
                'shard_count_configured': shard_count,
                'max_symbols_per_shard': max_per_shard,
                'p4_symbols': p4,
                'completed_shards': [],
                'shard_results': {},
                'note': 'P1/P2/P3/EDGE cover the sector-derived universe; P4 covers only the configured cohort.',
            }
            _atomic_json(manifest_path, manifest)

            started = time.perf_counter()
            summaries = []
            for idx, members, cohort in shards:
                shard_root = root / f'shard_{idx:02d}'
                shard_root.mkdir(mode=0o700, parents=True, exist_ok=True)
                try:
                    shard_root.chmod(0o700)
                except OSError:
                    pass

                src.cfg['symbols'] = list(members)
                src.symbols = tuple(members)
                scope = _scope(cfg, members, cohort, universe_hash)
                journal = Journal(shard_root / 'journal.sqlite', scope)
                try:
                    result = journal.run(
                        lambda keys, _src=src: _src.fetch(start, end, keys),
                        accept_removals=o['accept_removals'],
                        verify=o['verify'],
                        metadata={
                            'start': str(start),
                            'end': str(end),
                            'market_shard': idx,
                            'market_shard_count': shard_count,
                            'market_universe_count': len(universe),
                            'universe_sha256': universe_hash,
                            'universe_basis': UNIVERSE_BASIS,
                            'p4_cohort_symbols': list(cohort),
                            'p4_scope_note': 'P4 is cohort-limited, not full-market pairwise.',
                        },
                    )
                    result.update({
                        'journal': str(shard_root / 'journal.sqlite'),
                        'scope': scope,
                    })
                    run_file = shard_root / f"run_{result['tick']:08d}.json"
                    _atomic_json(run_file, result)
                    summaries.append(result)
                    manifest['completed_shards'].append(idx)
                    manifest['shard_results'][str(idx)] = {
                        'status': result['status'],
                        'tick': result['tick'],
                        'input_rows': result['input_rows'],
                        'changed_source_snapshots': result['changed_source_snapshots'],
                        'output_versions_written': result['output_versions_written'],
                        'current_output_counts': result['current_output_counts'],
                        'elapsed_including_commit_seconds': result.get('elapsed_including_commit_seconds'),
                    }
                    _atomic_json(manifest_path, manifest)
                finally:
                    journal.close()

            elapsed = time.perf_counter() - started

            def sum_map(key):
                total = {}
                for result in summaries:
                    for name, value in result.get(key, {}).items():
                        total[name] = total.get(name, 0) + value
                return dict(sorted(total.items()))

            coverage = {}
            for result in summaries:
                for row in result.get('observed_day_coverage', []):
                    item = coverage.setdefault(
                        row['date'],
                        {'date': row['date'], 'trade': 0, 'raw': 0, 'adjusted': 0},
                    )
                    for name in ('trade', 'raw', 'adjusted'):
                        item[name] += row.get(name, 0)

            aggregate = {
                'status': 'full_market_shadow_complete_with_p4_cohort',
                'start': str(start),
                'end': str(end),
                **universe_details,
                'market_universe_symbols': len(universe),
                'universe_sha256': universe_hash,
                'nonempty_shards': len(shards),
                'configured_shards': shard_count,
                'max_symbols_per_shard': max_per_shard,
                'p4_symbols': p4,
                'p4_scope_note': 'P4 remains limited to the configured cohort; P1/P2/P3/EDGE cover the sector-derived universe.',
                'input_rows': sum(x['input_rows'] for x in summaries),
                'rows_by_source': sum_map('rows_by_source'),
                'changed_source_snapshots': sum(x['changed_source_snapshots'] for x in summaries),
                'affected_symbols': sorted({s for x in summaries for s in x['affected_symbols']}),
                'affected_p4_pairs': sum(x['affected_p4_pairs'] for x in summaries),
                'evaluated_present_outputs': sum(x['evaluated_present_outputs'] for x in summaries),
                'output_versions_written': sum(x['output_versions_written'] for x in summaries),
                'tombstones': sum(x['tombstones'] for x in summaries),
                'current_output_counts': sum_map('current_output_counts'),
                'current_candidate_counts': sum_map('current_candidate_counts'),
                'full_recompute_checked': bool(o['verify']) and all(
                    x['full_recompute_checked'] for x in summaries
                ),
                'observed_day_coverage': [coverage[k] for k in sorted(coverage)],
                'source_read_seconds': sum(x.get('source_read_seconds', 0.0) for x in summaries),
                'elapsed_before_commit_seconds': sum(
                    x.get('elapsed_before_commit_seconds', 0.0) for x in summaries
                ),
                'elapsed_including_commit_seconds': sum(
                    x.get('elapsed_including_commit_seconds', 0.0) for x in summaries
                ),
                'elapsed_wall_seconds': elapsed,
                'shard_summaries': [
                    {
                        'shard': x['market_shard'],
                        'symbols': len(x['scope']['symbols']),
                        'input_rows': x['input_rows'],
                        'changed_source_snapshots': x['changed_source_snapshots'],
                        'output_versions_written': x['output_versions_written'],
                        'current_output_counts': x['current_output_counts'],
                        'elapsed_including_commit_seconds': x.get('elapsed_including_commit_seconds'),
                    }
                    for x in summaries
                ],
                'manifest': str(manifest_path),
                'preflight': preflight,
            }
            manifest['status'] = 'complete'
            manifest['aggregate'] = aggregate
            _atomic_json(manifest_path, manifest)
            _atomic_json(root / 'market_run_summary.json', aggregate)
            self.stdout.write(canon(aggregate))
        except Exception as exc:
            if manifest is not None and manifest_path is not None:
                manifest['status'] = 'partial_failure'
                manifest['failure'] = str(exc)
                _atomic_json(manifest_path, manifest)
            raise
        finally:
            src.close()
