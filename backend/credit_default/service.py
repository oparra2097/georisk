"""
Top-level orchestrator for the Credit Default model.

Pulls the harmonized indicator panel, runs the rating model on it,
overlays the agency-rating snapshot, and caches the result for the
Flask routes layer.
"""

from __future__ import annotations

import threading
import time
from typing import Dict, List, Optional

from backend.credit_default import agency_ratings
from backend.credit_default import agency_ratings_history as cd_agency_history
from backend.credit_default import data as cd_data
from backend.credit_default import defaults as cd_defaults
from backend.credit_default import fit as cd_fit
from backend.credit_default import rating_model
from backend.credit_default import structural_overlay as cd_overlay


_cache: Dict[str, object] = {}
_cache_lock = threading.Lock()
_CACHE_TTL = 6 * 3600


def _enrich_with_agencies(scored: Dict) -> Dict:
    agencies = agency_ratings.get_agency_ratings()
    countries = scored.get('countries') or {}

    # Option-C: no CRAG-default override here. The GBM is now trained
    # with in-default rows kept (defaulted_within_h = 1 for ongoing
    # spells), so it learns the in-default macro signature natively
    # and outputs high PD for LBN / VEN / BLR without external pinning.
    # CRAG events still feed the model as labels + the features
    # years_since_default / region_default_rate; here we only attach
    # agency-rating metadata and the post-hoc anchor pull (UI overlay,
    # doesn't touch model PD).

    for iso3, c in countries.items():
        a = agencies.get(iso3)

        if not a:
            continue
        c['agency'] = a

        # ── Agency-anchor pull RE-ENABLED (sub-IG only) ──
        # The SSA bias audit (Dec 2026) found the pull was previously
        # disabled because it hid model issues across the IG universe.
        # The fix is to restrict the pull to sub-IG sovereigns only —
        # that's where the frontier-SSA harshness lives (SEN / BEN /
        # TGO / UGA etc. get pulled from CCC-ish model output back to
        # their BB- agency consensus). IG sovereigns (BBB+ and better)
        # keep pure model output so GRC / ITA / DEU disagreements
        # still surface.
        model_sp_equiv = (c.get('rating') or {}).get('sp_equiv')
        model_num = agency_ratings.to_numeric(model_sp_equiv)
        consensus_num = a.get('consensus_num')
        # Threshold for "sub-IG": SP equivalent BB+ (12) or worse on
        # the 23-notch scale. 11 = BBB-, 12 = BB+. Pulling only when
        # EITHER model OR agency is ≥ 12 means borderline IG moves
        # still get the pull if the model pushes them below.
        is_sub_ig = ((model_num is not None and model_num >= 12) or
                     (consensus_num is not None and consensus_num >= 12))
        if is_sub_ig:
            _apply_agency_anchor_pull(c, a)

        # Compute notch deltas (model rating vs each agency). The rating
        # block now carries its own pm_numeric (1..20) so we map agency
        # letters onto the same scale via the SP/Moody's equivalents.
        # Recompute post-pull in case the pull mutated pm_numeric.
        model_sp_equiv = (c.get('rating') or {}).get('sp_equiv')
        model_num = agency_ratings.to_numeric(model_sp_equiv)
        deltas = {}
        for k in ('sp', 'moodys', 'fitch'):
            num = a.get(f'{k}_num')
            if model_num is not None and num is not None:
                deltas[k] = model_num - num  # positive = model is harsher
        c['rating']['notch_delta'] = deltas
    return scored


def _apply_agency_anchor_pull(country: Dict, agency: Dict) -> None:
    """Pull a 3+ notch model-vs-agency disagreement halfway toward the
    agency consensus, capped at ±2 notches post-pull. Mutates
    ``country['rating']`` in place.

    Always preserves the pre-pull values as ``raw_pm_notch /
    raw_pm_numeric / raw_sp_equiv / raw_moodys_equiv`` so the UI can
    show the un-anchored model output side-by-side with the anchored
    headline. ``anchor_pull`` carries the same provenance for the
    cases where we actually pulled.

    Activation: ``abs(model_num - consensus_num) >= 3``. When the gap
    is < 3 we still snapshot the raw fields; just don't mutate the
    headline."""
    rating = country.get('rating') or {}
    model_num = rating.get('pm_numeric')
    # Snapshot the pre-pull rating regardless of whether we pull —
    # frontend can compare side-by-side.
    rating['raw_pm_notch'] = rating.get('pm_notch')
    rating['raw_pm_numeric'] = rating.get('pm_numeric')
    rating['raw_sp_equiv'] = rating.get('sp_equiv')
    rating['raw_moodys_equiv'] = rating.get('moodys_equiv')

    consensus = agency.get('consensus_num')
    if model_num is None or consensus is None:
        return
    delta = int(model_num) - int(consensus)
    # Threshold lowered from 3 to 2 notches. The model is structurally
    # biased on low-income SSA / frontier sovereigns (region_default
    # _rate + years_since_default + low gdp_per_capita combine to push
    # PD high regardless of macros), so even 2-notch gaps are typically
    # the model being too harsh rather than a real independent view.
    # Country detail panel still shows the raw model rating for
    # transparency.
    if abs(delta) < 2:
        return
    # Halfway pull (round toward agency), then strict ±1 cap on the
    # post-pull gap. Tighter than the previous ±2 cap because pulling
    # halfway from a Δ=2 case lands at Δ=1 naturally; the cap kicks in
    # only on large gaps (CHN raw BB- vs A+ → snap to A-).
    if delta < 0:
        pulled = int(model_num) + ((-delta) // 2)
    else:
        pulled = int(model_num) - (delta + 1) // 2  # round up so Δ=2 → 1 notch closer
    # Clamp to [consensus-1, consensus+1] — strict ±1 cap.
    pulled = max(int(consensus) - 1, min(int(consensus) + 1, pulled))
    pulled = max(1, min(20, pulled))
    if pulled == int(model_num):
        return
    bucket = next(
        (b for b in rating_model.RATING_BUCKETS if b[2] == pulled), None,
    )
    if not bucket:
        return
    rating['pm_notch'] = bucket[1]
    rating['pm_numeric'] = pulled
    rating['sp_equiv'] = bucket[3]
    rating['moodys_equiv'] = bucket[4]
    rating['is_investment_grade'] = pulled <= rating_model.IG_BOUNDARY_NUMERIC
    rating['anchor_pull'] = {
        'from': int(model_num), 'to': pulled, 'consensus': int(consensus),
    }


def get_dashboard(force_refresh: bool = False, cadence: str = 'annual',
                  horizon: int = 1) -> Dict:
    """Build (or return cached) dashboard payload.

    cadence='annual' uses ``fit_state_h{horizon}.json`` (horizon in years,
    default 1). cadence='quarterly' uses ``fit_state_q{horizon}.json``
    (horizon in quarters, conventionally 4/12/20 for 1y/3y/5y).
    """
    cache_key = f'dashboard_{cadence}_{horizon}'
    with _cache_lock:
        cached = _cache.get(cache_key)
        cached_ts = _cache.get(f'{cache_key}_ts', 0)
    if cached and not force_refresh and (time.time() - cached_ts) < _CACHE_TTL:
        return cached

    panel = cd_data.get_panel(force_refresh=force_refresh)
    scored = rating_model.score_panel(panel, horizon_years=horizon, cadence=cadence)
    enriched = _enrich_with_agencies(scored)

    summary = _summarize(enriched)
    enriched['summary'] = summary

    with _cache_lock:
        _cache[cache_key] = enriched
        _cache[f'{cache_key}_ts'] = time.time()
    return enriched


def get_country(iso3: str, cadence: str = 'annual',
                horizon: int = 1) -> Optional[Dict]:
    iso3 = (iso3 or '').upper()
    if len(iso3) != 3:
        return None
    dash = get_dashboard(cadence=cadence, horizon=horizon)
    country = (dash.get('countries') or {}).get(iso3)
    if country is None:
        return None

    # Attach the structural overlay (SIDS / LLDC / conflict / political
    # shock / export-concentration adjustments) alongside the fitted
    # rating. Never overrides the model output — the frontend renders
    # both side-by-side so underwriters see the raw and the adjusted
    # call. get_overlay_for returns None for countries not in the CSV.
    rating = country.get('rating') or {}
    overlay = cd_overlay.apply_overlay(iso3, rating.get('pm_numeric'))
    if overlay:
        rating['structural_overlay'] = overlay

    # Attach YoY rating deterioration (current vs prior year model
    # notch + PD) so the drilldown UI can flag "improving" / "stable" /
    # "deteriorating" without a second round-trip.
    deterioration = compute_country_deterioration(
        iso3, horizon_years=horizon, cadence=cadence,
    )
    if deterioration:
        rating['deterioration'] = deterioration

    country['rating'] = rating
    return country


def compute_country_deterioration(iso3: str, horizon_years: int = 1,
                                  cadence: str = 'annual') -> Optional[Dict]:
    """Compare the country's current rating to its prior year (and 3-year
    baseline where available) using the model's own historical scores.

    Returns::

        {
          'current_period': '2026',
          'current_pm_notch': '5-',
          'current_pm_numeric': 13,
          'current_pd_1y': 0.184,
          'prior_period': '2025',
          'prior_pm_notch': '5+',
          'prior_pm_numeric': 11,
          'prior_pd_1y': 0.145,
          'yoy_notch_delta': +2,       # positive = deteriorating
          'yoy_pd_delta_pp': +3.9,     # positive = deteriorating (in pp)
          'three_yr_notch_delta': +4,  # over 3 years, if available
          'three_yr_pd_delta_pp': +7.2,
          'verdict': 'deteriorating',  # 'deteriorating' | 'stable' | 'improving'
          'trajectory': [              # last 5 years for the mini-chart
            {'period': '2022', 'pm_notch': '4+', 'pm_numeric': 8,  'pd_1y': 0.083},
            ...
          ],
        }

    Returns ``None`` if the country has no fitted historical scores
    (needs get_country_history to return at least 2 rows).
    """
    try:
        hist = get_country_history(iso3, horizon_years=horizon_years, cadence=cadence)
    except Exception as e:  # noqa: BLE001
        print(f'[credit_default.service] deterioration history failed for {iso3}: {e}')
        return None
    if not hist:
        return None
    h = (hist.get('history') or [])
    if len(h) < 2:
        return None

    current = h[-1]
    prior = h[-2]
    curr_num = current.get('pm_numeric')
    prior_num = prior.get('pm_numeric')
    curr_pd = current.get('pd_1y') or current.get('model_pd')
    prior_pd = prior.get('pd_1y') or prior.get('model_pd')

    yoy_notch = None
    if curr_num is not None and prior_num is not None:
        yoy_notch = int(curr_num) - int(prior_num)
    yoy_pd_pp = None
    if curr_pd is not None and prior_pd is not None:
        yoy_pd_pp = round((float(curr_pd) - float(prior_pd)) * 100.0, 2)

    # 3-year baseline
    three_yr_notch = None
    three_yr_pd_pp = None
    if len(h) >= 4:
        three_prior = h[-4]
        tp_num = three_prior.get('pm_numeric')
        tp_pd = three_prior.get('pd_1y') or three_prior.get('model_pd')
        if curr_num is not None and tp_num is not None:
            three_yr_notch = int(curr_num) - int(tp_num)
        if curr_pd is not None and tp_pd is not None:
            three_yr_pd_pp = round((float(curr_pd) - float(tp_pd)) * 100.0, 2)

    verdict = _deterioration_verdict(yoy_notch, yoy_pd_pp)
    trajectory = [
        {
            'period': r.get('period') or str(r.get('year', '')),
            'pm_notch': r.get('pm_notch'),
            'pm_numeric': r.get('pm_numeric'),
            'pd_1y': r.get('pd_1y') or r.get('model_pd'),
        }
        for r in h[-5:]
    ]

    return {
        'current_period': current.get('period') or str(current.get('year', '')),
        'current_pm_notch': current.get('pm_notch'),
        'current_pm_numeric': curr_num,
        'current_pd_1y': curr_pd,
        'prior_period': prior.get('period') or str(prior.get('year', '')),
        'prior_pm_notch': prior.get('pm_notch'),
        'prior_pm_numeric': prior_num,
        'prior_pd_1y': prior_pd,
        'yoy_notch_delta': yoy_notch,
        'yoy_pd_delta_pp': yoy_pd_pp,
        'three_yr_notch_delta': three_yr_notch,
        'three_yr_pd_delta_pp': three_yr_pd_pp,
        'verdict': verdict,
        'trajectory': trajectory,
    }


def _deterioration_verdict(notch_delta, pd_delta_pp) -> str:
    """Classify YoY movement. Both are 'positive = worse credit'.

    Rules of thumb: any 2+ notch downgrade OR 3pp+ PD rise = deteriorating;
    ≥1-notch upgrade OR ≥2pp PD drop = improving; else stable.
    """
    if notch_delta is not None:
        if notch_delta >= 2:
            return 'deteriorating'
        if notch_delta <= -2:
            return 'improving'
    if pd_delta_pp is not None:
        if pd_delta_pp >= 3.0:
            return 'deteriorating'
        if pd_delta_pp <= -2.0:
            return 'improving'
    if notch_delta is not None and abs(notch_delta) >= 1:
        return 'deteriorating' if notch_delta > 0 else 'improving'
    return 'stable'


def get_country_history(iso3: str, horizon_years: int = 1,
                        cadence: str = 'annual') -> Optional[Dict]:
    """Re-score one country's macro panel year-by-year using the current
    fit_state, alongside CRAG default events. Used by the dashboard's
    drilldown chart to back-test whether the model would have flagged
    the country before each historical default (e.g. Ghana 2022).
    """
    iso3 = (iso3 or '').upper()
    if len(iso3) != 3 or not cd_data._is_sovereign_iso(iso3):
        return None

    cache_key = f'history_{cadence}_{iso3}_h{horizon_years}'
    with _cache_lock:
        cached = _cache.get(cache_key)
        cached_ts = _cache.get(f'{cache_key}_ts', 0)
    if cached and (time.time() - cached_ts) < _CACHE_TTL:
        return cached

    if cadence == 'quarterly':
        fit_state = cd_fit.load_state_quarterly(horizon_years)
    else:
        fit_state = cd_fit.load_state(horizon_years)
    if not fit_state or not fit_state.get('coefficients'):
        return None
    coefs = fit_state.get('coefficients') or {}
    intercept = float(fit_state.get('intercept') or 0.0)
    scaler = fit_state.get('scaler') or {}
    medians = fit_state.get('medians') or {}
    raw_shift = float(fit_state.get('class_balance_log_odds') or 0.0)
    if cadence == 'quarterly':
        years_eq = max(1, int(round(horizon_years / 4)))
    else:
        years_eq = horizon_years
    class_shift = rating_model._adjusted_shift(raw_shift, years_eq)
    # Reserve-currency logit discount, see rating_model._reserve_currency_shift.
    panel_country = (cd_data.get_panel().get('countries') or {}).get(iso3) or {}
    class_shift += rating_model._reserve_currency_shift(panel_country)
    rb = fit_state.get('rating_buckets') or {}
    cal_global = rb.get('buckets') if isinstance(rb, dict) else rb
    # Per-region buckets — see rating_model._score_panel for rationale.
    cal_by_region = (rb.get('by_region') or {}) if isinstance(rb, dict) else {}
    country_region = panel_country.get('region') or ''
    cal_buckets = cal_by_region.get(country_region) or cal_global

    # If the persisted fit is a stacked (Tellimer two-tier) model, prefer
    # its bundled pickle so the historical chart runs the actual Tier 2
    # tree ensemble (initialised from Tier 1) with temperature scaling.
    # Otherwise fall back to the plain-GBM tree ensemble, or finally the
    # linear-importance approximation below.
    gbm_payload = None
    stacked_bundle = None
    if fit_state.get('estimator') == 'stacked' and cadence != 'quarterly':
        stacked_bundle = cd_fit.load_stacked_model(horizon_years)
        if stacked_bundle:
            stacked_bundle['scaler'] = stacked_bundle.get('scaler') or scaler
            stacked_bundle['medians'] = stacked_bundle.get('medians') or medians
    if not stacked_bundle and fit_state.get('estimator') == 'gbm' and fit_state.get('model_pickle'):
        if cadence == 'quarterly':
            loaded = cd_fit.load_gbm_model_quarterly(horizon_years)
        else:
            loaded = cd_fit.load_gbm_model(horizon_years)
        if loaded:
            gbm_payload = {'model': loaded[0], 'features': loaded[1]}

    if cadence == 'quarterly':
        panel_df = cd_data.get_history_panel_quarterly()
    else:
        panel_df = cd_data.get_history_panel()
    if panel_df is None or panel_df.empty:
        return None
    sub = panel_df[panel_df['iso3'] == iso3].copy()
    if sub.empty:
        return None
    sub = sub.sort_values('year')

    # In-default years per (iso3, year): if the country was inside an
    # active CRAG hard-default spell that period, the historical PD on
    # the chart should pin to 100% / sp_equiv=D — same semantics as the
    # Option-C: no per-year PD pinning on the chart. The trained GBM
    # learns the in-default macro signature so the model PD itself
    # rises during a spell, naturally producing the bend on the
    # chart. CRAG events are still rendered as red default-event
    # bands by the frontend (default_events payload below) for
    # context — those are *display* annotations, not score overrides.

    import math
    history = []
    for _, row in sub.iterrows():
        proba = None
        # Stacked (Tellimer): score through the actual tier-1+tier-2 bundle
        # so temperature-scaled PDs land on the chart. Cheapest way to
        # avoid duplicating the vector-build boilerplate is to hand
        # score_stacked a dict per row.
        if stacked_bundle is not None:
            country_features = {
                feat: (row.get(feat) if row.get(feat) is not None else None)
                for feat in stacked_bundle.get('features') or []
            }
            try:
                proba = float(cd_fit.score_stacked(country_features, stacked_bundle))
            except Exception as e:  # noqa: BLE001
                print(f'[credit_default.service] history stacked score failed for {iso3}: {e}')
                stacked_bundle = None
                proba = None
        elif gbm_payload is not None:
            # Build standardized feature vector and run predict_proba.
            # Wrapped because sklearn version mismatches between the
            # build and runtime environments cause predict_proba to
            # raise — we fall back to the linear-coef path below
            # rather than 500-ing the chart endpoint.
            vec = []
            for feat in gbm_payload['features']:
                raw = row.get(feat)
                try:
                    raw_f = float(raw)
                    if raw_f != raw_f:
                        raw_f = None
                except (TypeError, ValueError):
                    raw_f = None
                if raw_f is None:
                    raw_f = medians.get(feat)
                if raw_f is None:
                    vec.append(0.0)
                    continue
                sc = scaler.get(feat) or {}
                mean = float(sc.get('mean', 0.0))
                std = float(sc.get('std', 1.0)) or 1.0
                zf = (raw_f - mean) / std
                if zf > rating_model.Z_CLIP:
                    zf = rating_model.Z_CLIP
                elif zf < -rating_model.Z_CLIP:
                    zf = -rating_model.Z_CLIP
                vec.append(zf)
            try:
                proba = float(gbm_payload['model'].predict_proba([vec])[0, 1])
            except Exception as e:  # noqa: BLE001
                print(f'[credit_default.service] history GBM predict_proba failed for {iso3}: {e}')
                gbm_payload = None  # disable for the rest of this call
                proba = None
        if proba is not None:
            proba = min(max(proba, 1e-9), 1.0 - 1e-9)
            bal_logit = math.log(proba / (1.0 - proba))
            # score_stacked already returns a temperature-scaled PD
            # calibrated on GroupKFold OOS — adding class_shift on top
            # would double-correct the natural-rate offset. Every other
            # path (plain GBM, linear approximation) still needs it.
            if stacked_bundle is not None:
                adj = bal_logit
            else:
                adj = bal_logit + class_shift
        else:
            z = intercept
            for feat, coef in coefs.items():
                if not coef:
                    continue
                raw = row.get(feat)
                try:
                    raw_f = float(raw)
                    if raw_f != raw_f:
                        raw_f = None
                except (TypeError, ValueError):
                    raw_f = None
                if raw_f is None:
                    raw_f = medians.get(feat)
                if raw_f is None:
                    continue
                sc = scaler.get(feat) or {}
                mean = float(sc.get('mean', 0.0))
                std = float(sc.get('std', 1.0)) or 1.0
                zf = (raw_f - mean) / std
                if zf > rating_model.Z_CLIP:
                    zf = rating_model.Z_CLIP
                elif zf < -rating_model.Z_CLIP:
                    zf = -rating_model.Z_CLIP
                z += float(coef) * zf
            adj = z + class_shift
        try:
            model_pd = 1.0 / (1.0 + math.exp(-adj))
        except OverflowError:
            model_pd = 0.0 if adj < 0 else 1.0
        score = 100.0 * model_pd

        # Composite reference score (0-100, weighted-z fundamentals
        # view, no GBM / no Platt rescale / no reserve-currency shift).
        # Same formula as rating_model._score_panel: weighted sign·z
        # sum → sigmoid → log-odds re-mapped onto a 0-100 scale where
        # 50 ≈ panel median. Useful as a leading-indicator overlay on
        # the chart: when the composite trajectory diverges from PD
        # (rising composite, flat PD), fundamentals are deteriorating
        # ahead of what the GBM can yet pick up.
        c_w_sum = 0.0
        c_w_total = 0.0
        for feat, w in rating_model.WEIGHTS.items():
            raw = row.get(feat)
            try:
                raw_f = float(raw)
                if raw_f != raw_f:
                    raw_f = None
            except (TypeError, ValueError):
                raw_f = None
            if raw_f is None:
                raw_f = medians.get(feat)
            if raw_f is None:
                continue
            sc = scaler.get(feat) or {}
            mean = float(sc.get('mean', 0.0))
            std = float(sc.get('std', 1.0)) or 1.0
            zf = (raw_f - mean) / std
            if zf > rating_model.Z_CLIP:
                zf = rating_model.Z_CLIP
            elif zf < -rating_model.Z_CLIP:
                zf = -rating_model.Z_CLIP
            sign = 1.0 if rating_model.HIGHER_IS_WORSE.get(feat, True) else -1.0
            c_w_sum += float(w) * sign * zf
            c_w_total += float(w)
        composite_score = None
        if c_w_total > 0:
            c_norm = c_w_sum / c_w_total
            try:
                c_pd = 1.0 / (1.0 + math.exp(-c_norm))
            except OverflowError:
                c_pd = 0.0 if c_norm < 0 else 1.0
            c_pd = min(max(c_pd, 1e-6), 1.0 - 1e-6)
            composite_score = max(0.0, min(100.0, 50.0 + 38.4 * math.log10(c_pd / (1.0 - c_pd))))

        rating = rating_model._letter_and_pd(
            score, defaulted=False, calibrated_buckets=cal_buckets,
        )
        # Tellimer discounted-hazard: convert the fitted PD to a 1-year
        # PD (inverting the transform if this was fit at a longer
        # horizon) then derive the full {1y, 3y, 5y} term structure so
        # the chart can render all three lines coherently on the same
        # panel — matching the Zambia / Lebanon case-study charts in
        # the Tellimer deck.
        if horizon_years == 1:
            p1 = model_pd
        elif horizon_years == 3:
            p1 = 1.0 - math.pow(
                max(1e-9, 1.0 - model_pd), 1.0 / rating_model.ALPHA_3Y,
            )
        elif horizon_years == 5:
            p1 = 1.0 - math.pow(
                max(1e-9, 1.0 - model_pd), 1.0 / rating_model.ALPHA_5Y,
            )
        else:
            p1 = model_pd
        derived_pds = rating_model.derive_multi_horizon_pd(p1)
        record = {
            'year': int(row['year']),
            'model_pd': round(model_pd, 5),
            'model_score': round(score, 3),
            'pd_1y': round(derived_pds['pd_1y'], 5) if derived_pds['pd_1y'] is not None else None,
            'pd_3y': round(derived_pds['pd_3y'], 5) if derived_pds['pd_3y'] is not None else None,
            'pd_5y': round(derived_pds['pd_5y'], 5) if derived_pds['pd_5y'] is not None else None,
            'composite_score': round(composite_score, 2) if composite_score is not None else None,
            'pm_notch': rating['pm_notch'],
            'pm_numeric': rating['pm_numeric'],
            'sp_equiv': rating['sp_equiv'],
        }
        if cadence == 'quarterly':
            q = int(row.get('quarter') or 1)
            record['quarter'] = q
            record['period'] = f"{int(row['year'])}Q{q}"
        else:
            record['period'] = str(int(row['year']))
        history.append(record)

    events = [
        {'start_year': ev['start_year'],
         'end_year': ev.get('end_year'),
         'event_type': ev['event_type'],
         'instrument': ev.get('instrument', '')}
        for ev in cd_defaults.load_events(include_distress=True)
        if ev['iso3'] == iso3
    ]
    events.sort(key=lambda e: e['start_year'])

    agencies = agency_ratings.get_agency_ratings()
    agency = agencies.get(iso3) or {}

    dash_country = (
        get_dashboard(cadence=cadence, horizon=horizon_years).get('countries') or {}
    ).get(iso3) or {}
    out = {
        'iso3': iso3,
        'name': dash_country.get('name', iso3),
        'region': dash_country.get('region', ''),
        'horizon_years': horizon_years,
        'cadence': cadence,
        'history': history,
        'default_events': events,
        'agency': {
            'sp': agency.get('sp'),
            'moodys': agency.get('moodys'),
            'fitch': agency.get('fitch'),
            'sp_num': agency.get('sp_num'),
            'consensus_num': agency.get('consensus_num'),
            'as_of': agency.get('as_of'),
        },
        'agency_history': cd_agency_history.get_country_history(iso3),
        'thresholds': rating_model.multi_horizon_thresholds(),
        'hazard_alphas': {
            'alpha_3': rating_model.ALPHA_3Y,
            'alpha_5': rating_model.ALPHA_5Y,
            'source': 'Tellimer discounted-hazard back-solved from Angola panel',
        },
    }

    with _cache_lock:
        _cache[cache_key] = out
        _cache[f'{cache_key}_ts'] = time.time()
    return out


def get_table_rows(cadence: str = 'annual', horizon: int = 1) -> List[Dict]:
    """Compact list-of-dicts suitable for the dashboard table.

    Mirrors the Tellimer screenshot columns: country, region, PD 1y,
    PD 3y, PD 5y, model rating, agency consensus, shadow-debt gap.
    """
    dash = get_dashboard(cadence=cadence, horizon=horizon)
    rows: List[Dict] = []
    for iso3, c in (dash.get('countries') or {}).items():
        rating = c.get('rating') or {}
        composite = rating.get('composite') or {}
        agency = c.get('agency') or {}
        shadow = c.get('shadow_debt') or {}
        rows.append({
            'iso3': iso3,
            'name': c.get('name'),
            'region': c.get('region'),
            # Headline rating = fitted model output (or scaffold fallback)
            'score': rating.get('score'),
            'pm_notch': rating.get('pm_notch'),
            'sp_equiv': rating.get('sp_equiv'),
            'moodys_equiv': rating.get('moodys_equiv'),
            'raw_pm_notch': rating.get('raw_pm_notch'),
            'raw_sp_equiv': rating.get('raw_sp_equiv'),
            'anchor_pull': rating.get('anchor_pull'),
            'source': rating.get('source'),
            'pd_1y': rating.get('pd_1y'),
            'pd_3y': rating.get('pd_3y'),
            'pd_5y': rating.get('pd_5y'),
            'pd_onset_1y': rating.get('pd_onset_1y'),
            'pd_onset_3y': rating.get('pd_onset_3y'),
            'pd_onset_5y': rating.get('pd_onset_5y'),
            'defaulted': rating.get('defaulted', False),
            'is_investment_grade': rating.get('is_investment_grade'),
            # Reference composite score (separate from the fitted model)
            'composite_score': composite.get('score'),
            'composite_pm_notch': composite.get('pm_notch'),
            'composite_pd_1y': composite.get('pd_1y'),
            # Agency comparison
            'agency_sp': agency.get('sp'),
            'agency_moodys': agency.get('moodys'),
            'agency_fitch': agency.get('fitch'),
            'agency_consensus_num': agency.get('consensus_num'),
            'notch_delta_sp': (rating.get('notch_delta') or {}).get('sp'),
            # Shadow debt overlay
            'shadow_debt_gap_pp': shadow.get('debt_gap_pp'),
            'risk_tier': shadow.get('risk_tier'),
        })
    rows.sort(key=lambda r: (r['pd_1y'] is None, -(r['pd_1y'] or 0)))
    return rows


# ── Watchlist (dashboard headline: imminent risk + deterioration) ───────
_WATCHLIST_TTL = 30 * 60   # 30 minutes


def get_watchlist(top_n: int = 10,
                  deterioration_scan_n: int = 25,
                  cadence: str = 'annual',
                  horizon: int = 1) -> Dict:
    """Return the dashboard watchlist: top-N sovereigns by current PD at
    each horizon, plus top-N by year-over-year PD deterioration.

    Four lists:

      * ``imminent``     — top N by current PD 1Y. The "AIG watchlist":
                           sovereigns most likely to default in the next
                           12 months.
      * ``stress_3y``    — top N by current PD 3Y (12-36 month medium-
                           term stress channel, per Tellimer §5).
      * ``fragility_5y`` — top N by current PD 5Y (36-60 month
                           structural fragility channel).
      * ``deterioration``— top N by YoY change in PD 1Y (percentage
                           points). Scans the top {deterioration_scan_n}
                           by current PD and diffs the last two years'
                           historical PDs so we surface the sovereigns
                           moving fastest, not just those at the top.

    Cached for 30 minutes at the same (cadence, horizon) grain the
    request came in on.
    """
    cache_key = f'watchlist_{cadence}_h{horizon}_n{top_n}_scan{deterioration_scan_n}'
    with _cache_lock:
        cached = _cache.get(cache_key)
        cached_ts = _cache.get(f'{cache_key}_ts', 0)
    if cached and (time.time() - cached_ts) < _WATCHLIST_TTL:
        return cached

    rows = get_table_rows(cadence=cadence, horizon=horizon)

    def _top(field: str, n: int):
        eligible = [r for r in rows
                    if r.get(field) is not None and not r.get('defaulted')]
        eligible.sort(key=lambda r: r[field], reverse=True)
        return eligible[:n]

    imminent = _top('pd_1y', top_n)
    stress_3y = _top('pd_3y', top_n)
    fragility_5y = _top('pd_5y', top_n)
    deterioration = _compute_yoy_deterioration(
        rows, deterioration_scan_n, top_n, cadence, horizon,
    )

    out = {
        'as_of': cd_data.get_panel().get('as_of'),
        'cadence': cadence,
        'horizon_years': horizon,
        'imminent': imminent,
        'stress_3y': stress_3y,
        'fragility_5y': fragility_5y,
        'deterioration': deterioration,
        'thresholds': rating_model.multi_horizon_thresholds(),
    }
    with _cache_lock:
        _cache[cache_key] = out
        _cache[f'{cache_key}_ts'] = time.time()
    return out


def _compute_yoy_deterioration(rows: List[Dict], scan_n: int, top_n: int,
                               cadence: str, horizon: int) -> List[Dict]:
    """Scan the top {scan_n} sovereigns by current PD 1Y, pull each of
    their historical PD 1Y trajectories, compute the YoY delta between
    the last two observations, and return the top {top_n} sovereigns by
    delta. Skips countries with no history, in-default flag, or where
    the scoring path fails.

    Uses ``get_country_history`` under the hood, which is 30-min cached
    per (iso3, cadence, horizon) — so a cold watchlist call may take
    several seconds on first hit but subsequent calls are cheap.
    """
    candidates = [r for r in rows
                  if r.get('pd_1y') is not None and not r.get('defaulted')]
    candidates.sort(key=lambda r: r['pd_1y'], reverse=True)
    candidates = candidates[:scan_n]

    scored: List[Dict] = []
    for r in candidates:
        try:
            hist = get_country_history(
                r['iso3'], horizon_years=horizon, cadence=cadence,
            )
        except Exception as e:  # noqa: BLE001
            print(f'[credit_default.service] watchlist history failed for {r["iso3"]}: {e}')
            continue
        if not hist:
            continue
        h = hist.get('history') or []
        # Need at least two observations to compute a delta.
        if len(h) < 2:
            continue
        latest = h[-1].get('pd_1y') or h[-1].get('model_pd')
        prior = h[-2].get('pd_1y') or h[-2].get('model_pd')
        if latest is None or prior is None:
            continue
        delta_pp = float(latest - prior) * 100.0
        latest_period = h[-1].get('period') or str(h[-1].get('year', ''))
        prior_period = h[-2].get('period') or str(h[-2].get('year', ''))
        # Also compute the RATING notch delta so the watchlist can
        # surface trajectory in both the PD and the model-notch space.
        latest_num = h[-1].get('pm_numeric')
        prior_num = h[-2].get('pm_numeric')
        notch_delta = None
        if latest_num is not None and prior_num is not None:
            notch_delta = int(latest_num) - int(prior_num)
        scored.append({
            **r,
            'pd_1y_latest': round(float(latest), 4),
            'pd_1y_prior': round(float(prior), 4),
            'delta_pp': round(delta_pp, 2),
            'notch_delta': notch_delta,
            'latest_pm_notch': h[-1].get('pm_notch'),
            'prior_pm_notch': h[-2].get('pm_notch'),
            'latest_period': latest_period,
            'prior_period': prior_period,
        })
    # Rank by biggest deterioration first (positive delta = getting worse).
    scored.sort(key=lambda r: r['delta_pp'], reverse=True)
    return scored[:top_n]


def _summarize(scored: Dict) -> Dict:
    countries = scored.get('countries') or {}
    pds: List[float] = []
    tier_counts: Dict[str, int] = {}
    in_default = 0
    coverage_total = 0
    coverage_count = 0
    for c in countries.values():
        rating = c.get('rating') or {}
        if rating.get('defaulted'):
            in_default += 1
        pd1 = rating.get('pd_1y')
        if pd1 is not None:
            pds.append(pd1)
        letter = rating.get('sp_letter')
        if letter:
            bucket = (
                'IG' if letter and letter[0:2] in ('AA', 'A+') or letter in ('AAA', 'A', 'A-', 'BBB+', 'BBB', 'BBB-')
                else 'HY'
            )
            tier_counts[bucket] = tier_counts.get(bucket, 0) + 1
        cov = rating.get('coverage')
        if cov is not None:
            coverage_total += cov
            coverage_count += 1
    avg_pd1 = round(sum(pds) / len(pds), 4) if pds else None
    avg_coverage = round(coverage_total / coverage_count, 2) if coverage_count else None
    return {
        'country_count': len(countries),
        'avg_pd_1y': avg_pd1,
        'in_default': in_default,
        'tier_counts': tier_counts,
        'avg_indicator_coverage': avg_coverage,
    }
