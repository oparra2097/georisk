import os
from functools import wraps
from flask import Flask, render_template, redirect, url_for, request, jsonify
from flask_cors import CORS
from flask_login import LoginManager, current_user, login_required
from config import Config

# Install the in-memory log ring buffer BEFORE anything else logs anything,
# so the /debug endpoints can show the full warmup history.
from backend.log_capture import install as _install_log_capture
_install_log_capture()


def _gated_page(check_access, active_page: str, reason: str):
    """Build a Flask decorator that gates a page on a User method.

    `check_access` is a callable (user) -> bool. `reason` is shown on the
    access-denied page when the user is verified but not granted.
    """
    def decorator(f):
        @wraps(f)
        def decorated(*args, **kwargs):
            if not current_user.is_authenticated:
                if request.path.startswith('/api/'):
                    return jsonify({'error': 'Authentication required', 'login_url': '/auth/login'}), 401
                return redirect(url_for('auth.login', next=request.url))
            if not current_user.email_verified:
                if request.path.startswith('/api/'):
                    return jsonify({'error': 'Please verify your email first.'}), 403
                return render_template('access_denied.html',
                                       reason='Verify your email to continue.',
                                       active_page=active_page), 403
            if not check_access(current_user):
                if request.path.startswith('/api/'):
                    return jsonify({'error': f'{active_page} access is granted by the admin.'}), 403
                return render_template('access_denied.html',
                                       reason=reason,
                                       active_page=active_page), 403
            return f(*args, **kwargs)
        return decorated
    return decorator


def macro_access_required(f):
    return _gated_page(
        lambda u: u.has_macro_access(),
        active_page='macro-model',
        reason='Macro Model access is granted by the admin. Contact support to request access.',
    )(f)


def hpi_access_required(f):
    return _gated_page(
        lambda u: u.has_hpi_access(),
        active_page='house-prices',
        reason='US House Prices access is granted by the admin. Contact support to request access.',
    )(f)


from backend.routes import api_bp
from backend.economist import economist_bp
from backend.auth import auth_bp, user_loader, request_loader, init_auth_db, ADMIN_EMAIL
from backend.api_v1 import api_v1_bp
from backend.scheduler import init_scheduler
from backend.sharing import sharing_bp, meta_for_path, is_social_crawler
from backend.macro_model.routes import macro_model_bp
from backend.house_prices.routes import house_prices_bp
from backend.house_prices.forecast.routes import hpi_forecast_bp
from backend.data_centers.routes import data_centers_bp
from backend.data_centers.securitizations.routes import securitizations_bp
from backend.data_centers.private_credit.routes import private_credit_bp
from backend.credit_default.routes import credit_default_bp
from backend.rates.routes import us_rates_bp, em_rates_bp
from backend.series.routes import series_bp


def social_or_login_required(view):
    """Like @login_required, but lets social-media crawlers (LinkedIn, X,
    Slack, Substack, etc.) fetch the page unauthenticated so they can read
    the OG meta tags. Human visitors without a session still get redirected
    to the login screen.
    """
    @wraps(view)
    def wrapper(*args, **kwargs):
        if is_social_crawler(request.headers.get('User-Agent', '')):
            return view(*args, **kwargs)
        return login_required(view)(*args, **kwargs)
    return wrapper


def create_app():
    app = Flask(__name__,
                static_folder='static',
                template_folder='templates')
    app.config.from_object(Config)
    CORS(app, origins=[os.environ.get('CORS_ORIGIN', '*')])

    # ── Flask-Login ──────────────────────────────────────────────────────
    login_manager = LoginManager()
    login_manager.init_app(app)
    login_manager.login_view = 'auth.login'
    login_manager.user_loader(user_loader)
    # Bearer-token auth for /api/v1/* (and any other API-key consumer).
    # Returning None here falls through to cookie-session auth.
    login_manager.request_loader(request_loader)

    @login_manager.unauthorized_handler
    def unauthorized():
        if request.path.startswith('/api/'):
            return jsonify({'error': 'Authentication required', 'login_url': '/auth/login'}), 401
        return redirect(url_for('auth.login', next=request.url))

    # ── Slow-request log ─────────────────────────────────────────────────
    # Prints requests slower than SLOW_REQUEST_MS (default 1000) to stdout,
    # which Render/Fly show under Logs, e.g.
    #   [SLOW] 2.41s GET /api/markets 200
    # Logs the route pattern, never the real path or query string: paths
    # carry auth tokens (/auth/verify/<token>) and ?api_key= is accepted.
    import time as _time
    from flask import g
    slow_ms = int(os.environ.get('SLOW_REQUEST_MS', '1000'))

    @app.before_request
    def _start_request_timer():
        g._request_t0 = _time.perf_counter()

    @app.after_request
    def _log_slow_request(response):
        t0 = getattr(g, '_request_t0', None)
        if t0 is not None:
            elapsed = _time.perf_counter() - t0
            if elapsed * 1000 >= slow_ms:
                rule = request.url_rule.rule if request.url_rule else '(no route)'
                print(f'[SLOW] {elapsed:.2f}s {request.method} {rule} {response.status_code}', flush=True)
        return response

    # Inject admin_email into all templates
    @app.context_processor
    def inject_admin():
        return {'admin_email': ADMIN_EMAIL}

    # Inject Open Graph metadata for the current URL so every template
    # renders a shareable preview (LinkedIn, X, Substack, Slack, etc.)
    @app.context_processor
    def inject_og():
        return meta_for_path(request.path)

    # ── Blueprints ───────────────────────────────────────────────────────
    app.register_blueprint(api_bp, url_prefix='/api')
    app.register_blueprint(api_v1_bp, url_prefix='/api/v1')
    app.register_blueprint(economist_bp, url_prefix='/api')
    app.register_blueprint(macro_model_bp, url_prefix='/api/macro-model/us')
    app.register_blueprint(house_prices_bp, url_prefix='/api/house-prices')
    app.register_blueprint(hpi_forecast_bp, url_prefix='/api/house-prices/forecast')
    app.register_blueprint(data_centers_bp, url_prefix='/api/data-centers')
    app.register_blueprint(securitizations_bp, url_prefix='/api/securitizations')
    app.register_blueprint(private_credit_bp, url_prefix='/api/private-credit')
    app.register_blueprint(credit_default_bp, url_prefix='/api/credit-default')
    app.register_blueprint(us_rates_bp, url_prefix='/api/us-rates')
    app.register_blueprint(em_rates_bp, url_prefix='/api/em-rates')
    app.register_blueprint(series_bp)  # /api/series/* (data engine)
    app.register_blueprint(auth_bp, url_prefix='/auth')
    app.register_blueprint(sharing_bp)  # /og/* routes (public, no auth)

    # ── Routes ───────────────────────────────────────────────────────────
    def _gather_home_data():
        """Best-effort SSR payload for the home page.

        Uses ``cache_peek`` — reads the on-disk/in-memory cache only,
        never falls through to compute. If the cache is cold for a
        given piece, that field stays None and the frontend's async
        fetch takes over, exactly as it did before SSR. This keeps
        render time bounded (microseconds) regardless of cache state.
        """
        from backend.data_sources._cache import cache_peek
        data = {'bond_trades': None, 'fedwatch': None, 'edge': None,
                'target_mid': None}

        # bond-trades: @cached in bond_trades.py
        try:
            from backend.credit_default import bond_trades as _bt
            hit, val = cache_peek(_bt.get_bond_trades, top_n=3, min_edge_pct=0.5)
            if hit:
                data['bond_trades'] = val
        except Exception as _e:  # noqa: BLE001
            app.logger.debug(f'SSR bond_trades peek failed: {_e}')

        # fed funds curve: @cached in rates_futures.py.
        # We also need target_mid (uncached helper that triggers FRED).
        # Both reads go through cache_peek — if any is cold we leave
        # the whole fedwatch block None so the JS fetches.
        try:
            from backend.data_sources.rates_futures import get_fed_funds_curve
            from backend.rates.fedwatch import compute_fedwatch
            from backend.rates.fomc_calendar import get_upcoming_meetings
            from backend.rates.routes import peek_current_target_mid
            curve_hit, curve_payload = cache_peek(get_fed_funds_curve)
            mid_hit, target_mid = peek_current_target_mid()
            if curve_hit and mid_hit:
                meetings = get_upcoming_meetings(n=8)
                data['fedwatch'] = {
                    'target_mid': target_mid,
                    'grid': compute_fedwatch(
                        curve_payload.get('curve') or [],
                        current_target_mid=target_mid,
                        meetings=meetings,
                    ),
                    'spot': curve_payload.get('spot'),
                    'anchor_date': curve_payload.get('anchor_date'),
                }
                data['target_mid'] = target_mid
        except Exception as _e:  # noqa: BLE001
            app.logger.debug(f'SSR fedwatch peek failed: {_e}')

        # edge: compute_edge isn't @cached itself (it composes 2 cached
        # calls + macro model bootstrap). Peek each dependency and only
        # synthesize edge if all three are warm. Otherwise leave None
        # for the client fetch to populate.
        try:
            from backend.data_sources.rates_futures import get_fed_funds_curve
            from backend.rates.routes import peek_current_target_mid
            from backend.rates.routes import compute_edge
            curve_hit, _ = cache_peek(get_fed_funds_curve)
            mid_hit, _ = peek_current_target_mid()
            # Macro model bootstrap isn't via @cached — skip the SSR
            # path for edge entirely if either curve or mid is cold.
            # The compute_edge function will still work from the client
            # fetch and populate the cache; the next page load gets SSR.
            if curve_hit and mid_hit:
                data['edge'] = compute_edge(top_n=1)
        except Exception as _e:  # noqa: BLE001
            app.logger.debug(f'SSR edge peek failed: {_e}')

        return data

    @app.route('/')
    def home():
        return render_template('home.html', active_page='home',
                               home_data=_gather_home_data())

    @app.route('/georisk')
    def georisk():
        return render_template('georisk.html', active_page='georisk')

    @app.route('/models')
    def models():
        return render_template('models.html', active_page='models')

    @app.route('/about')
    def about():
        return render_template('about.html', active_page='about')

    @app.route('/data')
    @app.route('/data/<path:subpath>')
    def data(subpath=None):
        # /data is the series engine; /data/<category>/<dataset> keeps the
        # hand-built curated views (and every link already shared to them).
        if not subpath:
            return render_template('data_engine.html', active_page='data')
        authenticated = current_user.is_authenticated if current_user else False
        has_insurance = current_user.has_insurance_access() if authenticated else False
        return render_template('data.html', active_page='data',
                               is_authenticated=authenticated,
                               has_insurance_access=has_insurance)

    @app.route('/research')
    def research():
        return render_template('research.html', active_page='research')

    @app.route('/economist')
    @login_required
    def economist():
        return render_template('economist.html', active_page='economist')

    @app.route('/macro-model')
    @macro_access_required
    def macro_model():
        return render_template('macro_model.html', active_page='macro-model')

    @app.route('/us-rates')
    @macro_access_required
    def us_rates():
        return render_template('us_rates.html', active_page='us-rates')

    @app.route('/em-rates')
    @macro_access_required
    def em_rates():
        return render_template('em_rates.html', active_page='em-rates')

    @app.route('/house-prices')
    @hpi_access_required
    def house_prices():
        return render_template('house_prices.html', active_page='house-prices')

    @app.route('/data-centers')
    @social_or_login_required
    def data_centers():
        return render_template('data_centers.html', active_page='data-centers')

    @app.route('/securitizations')
    @social_or_login_required
    def securitizations():
        return render_template('securitizations.html', active_page='securitizations')

    @app.route('/credit-default')
    def credit_default():
        return render_template('credit_default.html', active_page='credit-default')

    @app.route('/labor-market')
    @social_or_login_required
    def labor_market():
        return render_template('labor_market.html', active_page='labor-market')

    @app.route('/cpi-release')
    @social_or_login_required
    def cpi_release():
        return render_template('cpi_release.html', active_page='cpi-release')

    @app.route('/em-fx-rates')
    def em_fx_rates():
        return render_template('em_fx_rates.html', active_page='em-fx-rates')

    # ── New product hubs (Sept 2026 rebrand) ─────────────────────────────
    # /country-risk, /commodities, /trades sit as top-level nav destinations
    # elevating the country-risk and commodities products (previously buried
    # under /data or reachable only via /models) and adding a dedicated trade
    # ideas board. Every legacy URL keeps working — these are additive.

    @app.route('/country-risk')
    @social_or_login_required
    def country_risk():
        return render_template('country_risk.html', active_page='country-risk')

    @app.route('/commodities')
    @app.route('/commodities/<commodity>')
    def commodities(commodity=None):
        return render_template('commodities.html', active_page='commodities',
                               focus_commodity=commodity)

    @app.route('/trades')
    @social_or_login_required
    def trades():
        return render_template('trades.html', active_page='trades')

    # Legacy /data/commodities/* deep-links → new /commodities page. The
    # data-state.js on /data will still resolve subpaths for legacy embeds
    # but a fresh visitor lands on the dedicated page.
    from flask import redirect
    @app.route('/data/commodities')
    @app.route('/data/commodities/<slug>')
    def _legacy_commodities(slug=None):
        if not slug:
            return redirect('/commodities', code=301)
        # Map old dataset slugs (forecast-oil / forecast-ag / etc.) to
        # commodity-family keys the new page recognises via ?focus=.
        mapping = {
            'forecast-oil': 'wti_crude', 'forecast-ag': 'wheat',
            'forecast-metals': 'copper', 'fertilizer-em-inflation': 'fertilizer',
        }
        commodity = mapping.get(slug, slug)
        return redirect(f'/commodities/{commodity}', code=301)

    # ── Init ─────────────────────────────────────────────────────────────
    init_auth_db()
    init_scheduler(app)
    return app


if __name__ == '__main__':
    app = create_app()
    app.run(debug=True, host='0.0.0.0', port=5000)
