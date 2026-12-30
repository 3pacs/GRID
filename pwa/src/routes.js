/**
 * routes.js — Single source of truth for all application routes.
 *
 * Each route entry carries:
 *   id         — the view identifier used in useStore / URL hash
 *   label      — display label (uppercase for tab bar, mixed-case for drawer)
 *   labelShort — short uppercase label used in tab bar (worldView tabs only)
 *   icon       — lucide-react component
 *   component  — relative path to the view module (for lazy import)
 *   group      — 'worldView' | 'markets' | 'research' | 'trading' | 'operations'
 *   nav        — 'tab' (primary tab bar) | 'drawer' (secondary drawer menu)
 *   desc       — one-line description shown in the drawer (drawer items only)
 *
 * Special-case routes (journal-entry, watchlist-analysis, sector-dive) are
 * rendered programmatically in app.jsx and are NOT listed here because they
 * are child views that are never directly addressable from the nav.
 */

import {
    Home, GitBranch, Network, Shield, Globe2, AlertTriangle, Zap,
    Radar, Activity, BarChart3, Layers,
    FlaskConical, Microscope, Target, TrendingUp, Atom, Settings, Terminal,
    FileText, Bot, Workflow, CircleDollarSign, Eye, BookOpen,
    Crosshair, Grid3X3, Calendar, Clock,
    PieChart,
    HeartPulse,
    LineChart,
    DollarSign,
    NotebookPen,
    Cpu,
    HelpCircle,
    Link2,
    MessageSquare,
    Trophy,
    MapPin, Search, Brain, GitMerge,
} from 'lucide-react';

export const routes = [
    /* ── World View: primary tab bar ─────────────────────────────── */
    {
        id: 'ten-year',
        label: '10-Year',
        labelShort: '10Y',
        icon: LineChart,
        component: './views/TenYearPortfolio.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Weekly long-horizon stock allocations from 10-year chart quality',
    },
    /*
     * Canvas is the operator's investigation surface (Sigma.js entity graph
     * with live signal pulses). Promoted from the Research drawer to the
     * primary tab bar 2026-09-10 (LEVER-PACKAGE.md Sprint 1). Operator
     * persona only — DAD_VIEWS in app.jsx still gates the simple shell.
     */
    {
        id: 'canvas',
        label: 'Canvas',
        labelShort: 'CANVAS',
        icon: Grid3X3,
        component: './views/Canvas.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Investigation canvas — entities, levers, and live signals on one graph',
    },
    /*
     * TPS (Trump-Proximity Score) remains in the primary world-view strip,
     * but the default landing route now starts on the 10-year portfolio query.
     */
    {
        id: 'tps',
        label: 'TPS',
        labelShort: 'TPS',
        icon: Crosshair,
        component: './views/TPS.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Daily Trump-Proximity Score watchlist with full evidence chain',
    },
    {
        id: 'surfacer',
        label: 'Surfacer',
        labelShort: 'SURFACE',
        icon: Crosshair,
        component: './views/Surfacer.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Ranked alpha candidates, evidence chains, invalidation gates',
    },
    {
        id: 'dashboard',
        label: 'Dashboard',
        labelShort: 'DASH',
        icon: Home,
        component: './views/Dashboard.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Main dashboard overview',
    },
    {
        id: 'money-flow',
        label: 'Money Flow',
        labelShort: 'FLOW',
        icon: GitBranch,
        component: './views/MoneyFlow.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Capital flow analysis',
    },
    {
        id: 'actor-network',
        label: 'Actors',
        labelShort: 'ACTORS',
        icon: Network,
        component: './views/ActorNetwork.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Actor influence network',
    },
    {
        id: 'actor-universe',
        label: 'Actors 3D',
        labelShort: 'ACTORS 3D',
        icon: Atom,
        component: './views/ActorUniverse.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: '3D actor universe visualization',
    },
    {
        id: 'lever-map',
        label: 'Levers',
        labelShort: 'LEVERS',
        icon: Layers,
        component: './views/LeverMap.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Market leverage map',
    },
    {
        id: 'cross-reference',
        label: 'Truth',
        labelShort: 'TRUTH',
        icon: Shield,
        component: './views/CrossReference.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Cross-reference truth engine',
    },
    {
        id: 'regime-analog',
        label: 'Analog',
        labelShort: 'ANALOG',
        icon: Radar,
        component: './views/RegimeAnalog.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Regime-matched conditional forecasts',
    },
    {
        id: 'globe',
        label: 'Globe',
        labelShort: 'GLOBE',
        icon: Globe2,
        component: './views/GlobeView.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Global market view',
    },
    {
        id: 'risk',
        label: 'Risk',
        labelShort: 'RISK',
        icon: AlertTriangle,
        component: './views/RiskMap.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Risk map & exposure',
    },
    {
        id: 'intelligence',
        label: 'Signal',
        labelShort: 'SIGNAL',
        icon: Zap,
        component: './views/IntelDashboard.jsx',
        group: 'worldView',
        nav: 'tab',
        desc: 'Intelligence signal dashboard',
    },

    /* ── Drawer: MARKETS section ─────────────────────────────────── */
    {
        id: 'regime',
        label: 'Regime',
        icon: Radar,
        component: './views/Regime.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Current market regime state',
    },
    {
        id: 'signals',
        label: 'Signals',
        icon: Activity,
        component: './views/Signals.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Live feature values',
    },
    {
        id: 'heatmap',
        label: 'Heatmap',
        icon: BarChart3,
        component: './views/Heatmap.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Sector & asset heatmap',
    },
    {
        id: 'gamma-board',
        label: 'Gamma Board',
        icon: Grid3X3,
        component: './views/GammaBoard.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'SPX, SPY and QQQ gamma walls and expiry heatmaps',
    },
    /*
     * God view (G9): Fed net liquidity, CFTC positioning and modeled SPY
     * dealer gamma, each with its own availability state and provenance.
     */
    {
        id: 'god-view',
        label: 'God View',
        icon: Eye,
        component: './views/GodView.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Fed liquidity, CFTC positioning and modeled dealer gamma, point in time',
    },
    {
        id: 'options',
        label: 'Options',
        icon: Layers,
        component: './views/Options.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Options flow & Greeks',
    },
    {
        id: 'flows',
        label: 'Flows',
        icon: CircleDollarSign,
        component: './views/Flows.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Sector flows & influence',
    },
    {
        id: 'earnings',
        label: 'Earnings',
        icon: Calendar,
        component: './views/EarningsCalendar.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Earnings calendar & surprise tracking',
    },
    {
        id: 'trends',
        label: 'Trends',
        icon: TrendingUp,
        component: './views/TrendTracker.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Momentum & rotation trends',
    },
    {
        id: 'attention',
        label: 'Attention Radar',
        icon: Radar,
        component: './views/AttentionRadar.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Wikipedia & Trends attention spikes before price action',
    },
    {
        id: 'milestones',
        label: 'Milestones',
        icon: Trophy,
        component: './views/MilestoneTracker.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Execution scorecard & milestone timeline for 118+ companies',
    },
    {
        id: 'catalyst-timeline',
        label: 'Catalyst Timeline',
        icon: Calendar,
        component: './views/CatalystTimeline.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Forward-looking milestones, catalysts, predictions with invalidation gates & value impact',
    },
    {
        id: 'timeline',
        label: 'Timeline',
        icon: Clock,
        component: './views/Timeline.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Forensic event timeline, causal arrows & pattern detection',
    },
    {
        id: 'why',
        label: 'Why Move?',
        icon: HelpCircle,
        component: './views/WhyView.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Forensic reconstruction: who, how much, when, why',
    },
    {
        id: 'influence',
        label: 'Influence',
        icon: Link2,
        component: './views/InfluenceNetwork.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Money-in-politics influence network',
    },
    {
        id: 'market-diary',
        label: 'Diary',
        icon: NotebookPen,
        component: './views/MarketDiary.jsx',
        group: 'markets',
        nav: 'drawer',
        desc: 'Daily market research journal',
    },

    /* ── Drawer: RESEARCH section ────────────────────────────────── */
    {
        id: 'thesis',
        label: 'Thesis',
        icon: Eye,
        component: './views/Thesis.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Unified market thesis & model views',
    },
    {
        id: 'correlation-matrix',
        label: 'Correlations',
        icon: Grid3X3,
        component: './views/CorrelationMatrix.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Cross-asset correlation matrix & regimes',
    },
    {
        id: 'discovery',
        label: 'Discovery',
        icon: FlaskConical,
        component: './views/Discovery.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Hypotheses & clustering',
    },
    {
        id: 'research-cards',
        label: 'Research Cards',
        icon: FileText,
        component: './views/ResearchCards.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'D1 event cards: evidence, contradictions and what was withheld',
    },
    {
        id: 'associations',
        label: 'Associations',
        icon: Network,
        component: './views/Associations.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Feature correlations & anomalies',
    },
    {
        id: 'backtest',
        label: 'Backtest',
        icon: TrendingUp,
        component: './views/Backtest.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Track record & paper trades',
    },
    {
        id: 'physics',
        label: 'Physics',
        icon: Atom,
        component: './views/Physics.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Market dynamics verification',
    },
    {
        id: 'models',
        label: 'Models',
        icon: Layers,
        component: './views/Models.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Model registry & governance',
    },
    {
        id: 'vault',
        label: 'Vault',
        icon: BookOpen,
        component: './views/Vault.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Intelligence vault & knowledge management',
    },
    {
        id: 'trial-gems',
        label: 'Trial Gems',
        labelShort: 'GEMS',
        icon: Microscope,
        component: './views/TrialGems.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Clinical trial catalyst signals',
    },

    {
        id: 'valuation',
        label: 'Valuation',
        icon: DollarSign,
        component: './views/Valuation.jsx',
        group: 'research',
        nav: 'drawer',
        desc: 'Intrinsic value + derivatives support model',
    },
    /* ── Drawer: INTELLIGENCE section ───────────────────────────── */
    {
        id: 'geo-flows',
        label: 'Geo Flows',
        icon: MapPin,
        component: './views/GeoFlows.jsx',
        group: 'intelligence',
        nav: 'drawer',
        desc: 'Capital flow arcs, actor locations, signal density on world map',
    },
    {
        id: 'intelligence-search',
        label: 'Intel Search',
        icon: Search,
        component: './views/IntelligenceSearchView.jsx',
        group: 'intelligence',
        nav: 'drawer',
        desc: 'Full-text search across 2M actors, signals, hypotheses, snapshots',
    },
    {
        id: 'graph-analytics',
        label: 'Graph Analytics',
        icon: GitMerge,
        component: './views/SpiderStats.jsx',
        group: 'intelligence',
        nav: 'drawer',
        desc: 'PageRank, communities, centrality — 2.7M node actor graph',
    },
    {
        id: 'causal-map',
        label: 'Causal Map',
        icon: Brain,
        component: './views/Timeline.jsx',
        group: 'intelligence',
        nav: 'drawer',
        desc: 'Lever → effect causal arrows on forensic timeline',
    },

    /* ── Drawer: TRADING section ─────────────────────────────────── */
    {
        id: 'edge-scanner',
        label: 'Edges',
        icon: Brain,
        component: './views/EdgeScanner.jsx',
        group: 'trading',
        nav: 'drawer',
        desc: 'Structural mispricing levers and public clue chains',
    },
    {
        id: 'predictions',
        label: 'Predictions',
        icon: Target,
        component: './views/Predictions.jsx',
        group: 'trading',
        nav: 'drawer',
        desc: 'Oracle predictions & track record',
    },
    {
        id: 'portfolio',
        label: 'Portfolio',
        icon: PieChart,
        component: './views/Portfolio.jsx',
        group: 'trading',
        nav: 'drawer',
        desc: 'Position analytics & allocation',
    },
    {
        id: 'strategy',
        label: 'Strategy',
        icon: Crosshair,
        component: './views/Strategy.jsx',
        group: 'trading',
        nav: 'drawer',
        desc: 'Regime-linked action plans',
    },
    {
        id: 'strategies',
        label: 'Paper Trading',
        icon: LineChart,
        component: './views/Strategies.jsx',
        group: 'trading',
        nav: 'drawer',
        desc: 'Backtest winners & live paper strategies',
    },
    {
        id: 'journal',
        label: 'Journal',
        icon: BookOpen,
        component: './views/Journal.jsx',
        group: 'trading',
        nav: 'drawer',
        desc: 'Decision log & outcomes',
    },

    /* ── Drawer: OPERATIONS section ──────────────────────────────── */
    {
        id: 'settings',
        label: 'Settings',
        icon: Settings,
        component: './views/Settings.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Connection & logout',
    },
    {
        id: 'spider-stats',
        label: 'Spider',
        icon: Network,
        component: './views/SpiderStats.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Connection mapping spider stats & graph health',
    },
    {
        id: 'pipeline-health',
        label: 'Pipeline',
        icon: HeartPulse,
        component: './views/PipelineHealth.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Data pipeline health & freshness',
    },
    {
        id: 'operator',
        label: 'Operator',
        icon: Activity,
        component: './views/Operator.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Hermes status, issue triage, and repair loop telemetry',
    },
    {
        id: 'snapshots',
        label: 'Snapshots',
        icon: Clock,
        component: './views/Snapshots.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Pipeline snapshots, history, and comparison tools',
    },
    {
        id: 'system',
        label: 'System',
        icon: Terminal,
        component: './views/SystemLogs.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Logs, config & sources',
    },
    {
        id: 'agents',
        label: 'Agents',
        icon: Bot,
        component: './views/Agents.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Multi-agent deliberation',
    },
    {
        id: 'briefings',
        label: 'Briefings',
        icon: FileText,
        component: './views/Briefings.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'AI market analysis reports',
    },
    {
        id: 'archive',
        label: 'Archive',
        icon: FileText,
        component: './views/Archive.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Deep dives, audio, post-mortems — permanent research archive',
    },
    {
        id: 'workflows',
        label: 'Workflows',
        icon: Workflow,
        component: './views/Workflows.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Data & compute pipelines',
    },
    {
        id: 'weights',
        label: 'Weights',
        icon: Settings,
        component: './views/WeightSliders.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Tune regime feature influence',
    },
    {
        id: 'hyperspace',
        label: 'Hyperspace',
        icon: Globe2,
        component: './views/Hyperspace.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'Distributed compute node',
    },
    {
        id: 'architecture',
        label: 'Architecture',
        icon: Cpu,
        component: './views/AppArchitecture.jsx',
        group: 'operations',
        nav: 'drawer',
        desc: 'System blueprint & data flows',
    },
];

/* ── Derived helpers consumed by NavBar and app.jsx ─────────────── */

const PRIMARY_TAB_IDS = new Set([
    'ten-year',
    'canvas',
    'surfacer',
    'dashboard',
    'money-flow',
    'actor-network',
    'risk',
    'intelligence',
]);

const MAIN_DRAWER_SECTION_IDS = {
    MARKETS: [
        'regime',
        'signals',
        'heatmap',
        'gamma-board',
        'god-view',
        'options',
        'flows',
        'earnings',
        'trends',
        'attention',
        'catalyst-timeline',
        'why',
    ],
    INTELLIGENCE: [
        'intelligence-search',
        'geo-flows',
    ],
    RESEARCH: [
        'thesis',
        'trial-gems',
        'valuation',
    ],
    TRADING: [
        'edge-scanner',
        'predictions',
        'strategy',
        'journal',
    ],
};

// Backend search results can still emit legacy alias ids; normalize them to
// the canonical route instead of surfacing duplicate destinations.
const ROUTE_ACTION_ALIASES = new Map([
    ['graph-analytics', 'spider-stats'],
    ['causal-map', 'timeline'],
]);

const EXTRA_NAV_ACTION_IDS = new Set([
    'home',
    'intel-mod',
    'intel-submit',
    'journal-entry',
    'watchlist-analysis',
    'sector-dive',
    'associations-legacy',
    'login',
]);

export const hiddenDrawerRouteIds = new Set([
    'graph-analytics',
    'causal-map',
]);

const HOMEWORK_ROUTE_IDS = new Set([
    'actor-universe',
    'lever-map',
    'cross-reference',
    'regime-analog',
    'globe',
    'correlation-matrix',
    'discovery',
    'research-cards',
    'associations',
    'backtest',
    'physics',
    'models',
    'vault',
    'market-diary',
    'timeline',
    'influence',
    'portfolio',
    'strategies',
    'milestones',
    'settings',
    'spider-stats',
    'pipeline-health',
    'operator',
    'snapshots',
    'system',
    'agents',
    'briefings',
    'archive',
    'workflows',
    'weights',
    'hyperspace',
    'architecture',
]);

const routeById = new Map(routes.map(route => [route.id, route]));

export function normalizeNavigableRouteId(routeId) {
    if (typeof routeId !== 'string' || routeId.trim() === '') {
        return null;
    }
    const normalized = ROUTE_ACTION_ALIASES.get(routeId) || routeId;
    if (routeById.has(normalized) || EXTRA_NAV_ACTION_IDS.has(normalized)) {
        return normalized;
    }
    return null;
}

export function isNavigableRouteId(routeId) {
    return normalizeNavigableRouteId(routeId) !== null;
}

/** Routes that appear as primary tabs in the nav bar. */
export const tabRoutes = routes.filter(route => route.nav === 'tab' && PRIMARY_TAB_IDS.has(route.id));

/** Former top-level tabs that remain accessible but no longer deserve top billing. */
export const secondaryTabRoutes = routes.filter(route => route.nav === 'tab' && !PRIMARY_TAB_IDS.has(route.id));

/** Set of tab route IDs — used to determine if a drawer-only view is active. */
export const tabRouteIds = new Set(tabRoutes.map(r => r.id));

/**
 * Drawer routes organised into the user-facing sections.
 * Shape mirrors the previous drawerSections array in NavBar.jsx.
 */
export const drawerSections = [
    ...Object.entries(MAIN_DRAWER_SECTION_IDS).map(([label, ids]) => ({
        label,
        items: ids
            .map(id => routeById.get(id))
            .filter(route => route && !hiddenDrawerRouteIds.has(route.id)),
    })),
    {
        label: 'HOMEWORK',
        items: [
            ...secondaryTabRoutes,
            ...routes.filter(route =>
                route.nav === 'drawer'
                && HOMEWORK_ROUTE_IDS.has(route.id)
                && !hiddenDrawerRouteIds.has(route.id)
            ),
        ],
    },
].filter(section => section.items.length > 0);
