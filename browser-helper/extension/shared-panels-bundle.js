import { createExtensionPanelBridge, describeHostCapabilities, formatJobIdentityKey } from "./panel-bridge.js";
//#region \0rolldown/runtime.js
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __commonJSMin = (cb, mod) => () => (mod || (cb((mod = { exports: {} }).exports, mod), cb = null), mod.exports);
var __copyProps = (to, from, except, desc) => {
	if (from && typeof from === "object" || typeof from === "function") for (var keys = __getOwnPropNames(from), i = 0, n = keys.length, key; i < n; i++) {
		key = keys[i];
		if (!__hasOwnProp.call(to, key) && key !== except) __defProp(to, key, {
			get: ((k) => from[k]).bind(null, key),
			enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable
		});
	}
	return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(isNodeMode || !mod || !mod.__esModule || !__hasOwnProp.call(mod, "default") ? __defProp(target, "default", {
	value: mod,
	enumerable: true
}) : target, mod));
//#endregion
//#region trove/node_modules/.bun/react@18.3.1/node_modules/react/cjs/react.production.min.js
/**
* @license React
* react.production.min.js
*
* Copyright (c) Facebook, Inc. and its affiliates.
*
* This source code is licensed under the MIT license found in the
* LICENSE file in the root directory of this source tree.
*/
var require_react_production_min = /* @__PURE__ */ __commonJSMin(((exports) => {
	var l = Symbol.for("react.element");
	var n = Symbol.for("react.portal");
	var p = Symbol.for("react.fragment");
	var q = Symbol.for("react.strict_mode");
	var r = Symbol.for("react.profiler");
	var t = Symbol.for("react.provider");
	var u = Symbol.for("react.context");
	var v = Symbol.for("react.forward_ref");
	var w = Symbol.for("react.suspense");
	var x = Symbol.for("react.memo");
	var y = Symbol.for("react.lazy");
	var z = Symbol.iterator;
	function A(a) {
		if (null === a || "object" !== typeof a) return null;
		a = z && a[z] || a["@@iterator"];
		return "function" === typeof a ? a : null;
	}
	var B = {
		isMounted: function() {
			return !1;
		},
		enqueueForceUpdate: function() {},
		enqueueReplaceState: function() {},
		enqueueSetState: function() {}
	};
	var C = Object.assign;
	var D = {};
	function E(a, b, e) {
		this.props = a;
		this.context = b;
		this.refs = D;
		this.updater = e || B;
	}
	E.prototype.isReactComponent = {};
	E.prototype.setState = function(a, b) {
		if ("object" !== typeof a && "function" !== typeof a && null != a) throw Error("setState(...): takes an object of state variables to update or a function which returns an object of state variables.");
		this.updater.enqueueSetState(this, a, b, "setState");
	};
	E.prototype.forceUpdate = function(a) {
		this.updater.enqueueForceUpdate(this, a, "forceUpdate");
	};
	function F() {}
	F.prototype = E.prototype;
	function G(a, b, e) {
		this.props = a;
		this.context = b;
		this.refs = D;
		this.updater = e || B;
	}
	var H = G.prototype = new F();
	H.constructor = G;
	C(H, E.prototype);
	H.isPureReactComponent = !0;
	var I = Array.isArray;
	var J = Object.prototype.hasOwnProperty;
	var K = { current: null };
	var L = {
		key: !0,
		ref: !0,
		__self: !0,
		__source: !0
	};
	function M(a, b, e) {
		var d, c = {}, k = null, h = null;
		if (null != b) for (d in void 0 !== b.ref && (h = b.ref), void 0 !== b.key && (k = "" + b.key), b) J.call(b, d) && !L.hasOwnProperty(d) && (c[d] = b[d]);
		var g = arguments.length - 2;
		if (1 === g) c.children = e;
		else if (1 < g) {
			for (var f = Array(g), m = 0; m < g; m++) f[m] = arguments[m + 2];
			c.children = f;
		}
		if (a && a.defaultProps) for (d in g = a.defaultProps, g) void 0 === c[d] && (c[d] = g[d]);
		return {
			$$typeof: l,
			type: a,
			key: k,
			ref: h,
			props: c,
			_owner: K.current
		};
	}
	function N(a, b) {
		return {
			$$typeof: l,
			type: a.type,
			key: b,
			ref: a.ref,
			props: a.props,
			_owner: a._owner
		};
	}
	function O(a) {
		return "object" === typeof a && null !== a && a.$$typeof === l;
	}
	function escape(a) {
		var b = {
			"=": "=0",
			":": "=2"
		};
		return "$" + a.replace(/[=:]/g, function(a) {
			return b[a];
		});
	}
	var P = /\/+/g;
	function Q(a, b) {
		return "object" === typeof a && null !== a && null != a.key ? escape("" + a.key) : b.toString(36);
	}
	function R(a, b, e, d, c) {
		var k = typeof a;
		if ("undefined" === k || "boolean" === k) a = null;
		var h = !1;
		if (null === a) h = !0;
		else switch (k) {
			case "string":
			case "number":
				h = !0;
				break;
			case "object": switch (a.$$typeof) {
				case l:
				case n: h = !0;
			}
		}
		if (h) return h = a, c = c(h), a = "" === d ? "." + Q(h, 0) : d, I(c) ? (e = "", null != a && (e = a.replace(P, "$&/") + "/"), R(c, b, e, "", function(a) {
			return a;
		})) : null != c && (O(c) && (c = N(c, e + (!c.key || h && h.key === c.key ? "" : ("" + c.key).replace(P, "$&/") + "/") + a)), b.push(c)), 1;
		h = 0;
		d = "" === d ? "." : d + ":";
		if (I(a)) for (var g = 0; g < a.length; g++) {
			k = a[g];
			var f = d + Q(k, g);
			h += R(k, b, e, f, c);
		}
		else if (f = A(a), "function" === typeof f) for (a = f.call(a), g = 0; !(k = a.next()).done;) k = k.value, f = d + Q(k, g++), h += R(k, b, e, f, c);
		else if ("object" === k) throw b = String(a), Error("Objects are not valid as a React child (found: " + ("[object Object]" === b ? "object with keys {" + Object.keys(a).join(", ") + "}" : b) + "). If you meant to render a collection of children, use an array instead.");
		return h;
	}
	function S(a, b, e) {
		if (null == a) return a;
		var d = [], c = 0;
		R(a, d, "", "", function(a) {
			return b.call(e, a, c++);
		});
		return d;
	}
	function T(a) {
		if (-1 === a._status) {
			var b = a._result;
			b = b();
			b.then(function(b) {
				if (0 === a._status || -1 === a._status) a._status = 1, a._result = b;
			}, function(b) {
				if (0 === a._status || -1 === a._status) a._status = 2, a._result = b;
			});
			-1 === a._status && (a._status = 0, a._result = b);
		}
		if (1 === a._status) return a._result.default;
		throw a._result;
	}
	var U = { current: null };
	var V = { transition: null };
	var W = {
		ReactCurrentDispatcher: U,
		ReactCurrentBatchConfig: V,
		ReactCurrentOwner: K
	};
	function X() {
		throw Error("act(...) is not supported in production builds of React.");
	}
	exports.Children = {
		map: S,
		forEach: function(a, b, e) {
			S(a, function() {
				b.apply(this, arguments);
			}, e);
		},
		count: function(a) {
			var b = 0;
			S(a, function() {
				b++;
			});
			return b;
		},
		toArray: function(a) {
			return S(a, function(a) {
				return a;
			}) || [];
		},
		only: function(a) {
			if (!O(a)) throw Error("React.Children.only expected to receive a single React element child.");
			return a;
		}
	};
	exports.Component = E;
	exports.Fragment = p;
	exports.Profiler = r;
	exports.PureComponent = G;
	exports.StrictMode = q;
	exports.Suspense = w;
	exports.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED = W;
	exports.act = X;
	exports.cloneElement = function(a, b, e) {
		if (null === a || void 0 === a) throw Error("React.cloneElement(...): The argument must be a React element, but you passed " + a + ".");
		var d = C({}, a.props), c = a.key, k = a.ref, h = a._owner;
		if (null != b) {
			void 0 !== b.ref && (k = b.ref, h = K.current);
			void 0 !== b.key && (c = "" + b.key);
			if (a.type && a.type.defaultProps) var g = a.type.defaultProps;
			for (f in b) J.call(b, f) && !L.hasOwnProperty(f) && (d[f] = void 0 === b[f] && void 0 !== g ? g[f] : b[f]);
		}
		var f = arguments.length - 2;
		if (1 === f) d.children = e;
		else if (1 < f) {
			g = Array(f);
			for (var m = 0; m < f; m++) g[m] = arguments[m + 2];
			d.children = g;
		}
		return {
			$$typeof: l,
			type: a.type,
			key: c,
			ref: k,
			props: d,
			_owner: h
		};
	};
	exports.createContext = function(a) {
		a = {
			$$typeof: u,
			_currentValue: a,
			_currentValue2: a,
			_threadCount: 0,
			Provider: null,
			Consumer: null,
			_defaultValue: null,
			_globalName: null
		};
		a.Provider = {
			$$typeof: t,
			_context: a
		};
		return a.Consumer = a;
	};
	exports.createElement = M;
	exports.createFactory = function(a) {
		var b = M.bind(null, a);
		b.type = a;
		return b;
	};
	exports.createRef = function() {
		return { current: null };
	};
	exports.forwardRef = function(a) {
		return {
			$$typeof: v,
			render: a
		};
	};
	exports.isValidElement = O;
	exports.lazy = function(a) {
		return {
			$$typeof: y,
			_payload: {
				_status: -1,
				_result: a
			},
			_init: T
		};
	};
	exports.memo = function(a, b) {
		return {
			$$typeof: x,
			type: a,
			compare: void 0 === b ? null : b
		};
	};
	exports.startTransition = function(a) {
		var b = V.transition;
		V.transition = {};
		try {
			a();
		} finally {
			V.transition = b;
		}
	};
	exports.unstable_act = X;
	exports.useCallback = function(a, b) {
		return U.current.useCallback(a, b);
	};
	exports.useContext = function(a) {
		return U.current.useContext(a);
	};
	exports.useDebugValue = function() {};
	exports.useDeferredValue = function(a) {
		return U.current.useDeferredValue(a);
	};
	exports.useEffect = function(a, b) {
		return U.current.useEffect(a, b);
	};
	exports.useId = function() {
		return U.current.useId();
	};
	exports.useImperativeHandle = function(a, b, e) {
		return U.current.useImperativeHandle(a, b, e);
	};
	exports.useInsertionEffect = function(a, b) {
		return U.current.useInsertionEffect(a, b);
	};
	exports.useLayoutEffect = function(a, b) {
		return U.current.useLayoutEffect(a, b);
	};
	exports.useMemo = function(a, b) {
		return U.current.useMemo(a, b);
	};
	exports.useReducer = function(a, b, e) {
		return U.current.useReducer(a, b, e);
	};
	exports.useRef = function(a) {
		return U.current.useRef(a);
	};
	exports.useState = function(a) {
		return U.current.useState(a);
	};
	exports.useSyncExternalStore = function(a, b, e) {
		return U.current.useSyncExternalStore(a, b, e);
	};
	exports.useTransition = function() {
		return U.current.useTransition();
	};
	exports.version = "18.3.1";
}));
//#endregion
//#region trove/apps/web/node_modules/react/index.js
var require_react = /* @__PURE__ */ __commonJSMin(((exports, module) => {
	module.exports = require_react_production_min();
}));
//#endregion
//#region trove/node_modules/.bun/scheduler@0.23.2/node_modules/scheduler/cjs/scheduler.production.min.js
/**
* @license React
* scheduler.production.min.js
*
* Copyright (c) Facebook, Inc. and its affiliates.
*
* This source code is licensed under the MIT license found in the
* LICENSE file in the root directory of this source tree.
*/
var require_scheduler_production_min = /* @__PURE__ */ __commonJSMin(((exports) => {
	function f(a, b) {
		var c = a.length;
		a.push(b);
		a: for (; 0 < c;) {
			var d = c - 1 >>> 1, e = a[d];
			if (0 < g(e, b)) a[d] = b, a[c] = e, c = d;
			else break a;
		}
	}
	function h(a) {
		return 0 === a.length ? null : a[0];
	}
	function k(a) {
		if (0 === a.length) return null;
		var b = a[0], c = a.pop();
		if (c !== b) {
			a[0] = c;
			a: for (var d = 0, e = a.length, w = e >>> 1; d < w;) {
				var m = 2 * (d + 1) - 1, C = a[m], n = m + 1, x = a[n];
				if (0 > g(C, c)) n < e && 0 > g(x, C) ? (a[d] = x, a[n] = c, d = n) : (a[d] = C, a[m] = c, d = m);
				else if (n < e && 0 > g(x, c)) a[d] = x, a[n] = c, d = n;
				else break a;
			}
		}
		return b;
	}
	function g(a, b) {
		var c = a.sortIndex - b.sortIndex;
		return 0 !== c ? c : a.id - b.id;
	}
	if ("object" === typeof performance && "function" === typeof performance.now) {
		var l = performance;
		exports.unstable_now = function() {
			return l.now();
		};
	} else {
		var p = Date, q = p.now();
		exports.unstable_now = function() {
			return p.now() - q;
		};
	}
	var r = [];
	var t = [];
	var u = 1;
	var v = null;
	var y = 3;
	var z = !1;
	var A = !1;
	var B = !1;
	var D = "function" === typeof setTimeout ? setTimeout : null;
	var E = "function" === typeof clearTimeout ? clearTimeout : null;
	var F = "undefined" !== typeof setImmediate ? setImmediate : null;
	"undefined" !== typeof navigator && void 0 !== navigator.scheduling && void 0 !== navigator.scheduling.isInputPending && navigator.scheduling.isInputPending.bind(navigator.scheduling);
	function G(a) {
		for (var b = h(t); null !== b;) {
			if (null === b.callback) k(t);
			else if (b.startTime <= a) k(t), b.sortIndex = b.expirationTime, f(r, b);
			else break;
			b = h(t);
		}
	}
	function H(a) {
		B = !1;
		G(a);
		if (!A) if (null !== h(r)) A = !0, I(J);
		else {
			var b = h(t);
			null !== b && K(H, b.startTime - a);
		}
	}
	function J(a, b) {
		A = !1;
		B && (B = !1, E(L), L = -1);
		z = !0;
		var c = y;
		try {
			G(b);
			for (v = h(r); null !== v && (!(v.expirationTime > b) || a && !M());) {
				var d = v.callback;
				if ("function" === typeof d) {
					v.callback = null;
					y = v.priorityLevel;
					var e = d(v.expirationTime <= b);
					b = exports.unstable_now();
					"function" === typeof e ? v.callback = e : v === h(r) && k(r);
					G(b);
				} else k(r);
				v = h(r);
			}
			if (null !== v) var w = !0;
			else {
				var m = h(t);
				null !== m && K(H, m.startTime - b);
				w = !1;
			}
			return w;
		} finally {
			v = null, y = c, z = !1;
		}
	}
	var N = !1;
	var O = null;
	var L = -1;
	var P = 5;
	var Q = -1;
	function M() {
		return exports.unstable_now() - Q < P ? !1 : !0;
	}
	function R() {
		if (null !== O) {
			var a = exports.unstable_now();
			Q = a;
			var b = !0;
			try {
				b = O(!0, a);
			} finally {
				b ? S() : (N = !1, O = null);
			}
		} else N = !1;
	}
	var S;
	if ("function" === typeof F) S = function() {
		F(R);
	};
	else if ("undefined" !== typeof MessageChannel) {
		var T = new MessageChannel(), U = T.port2;
		T.port1.onmessage = R;
		S = function() {
			U.postMessage(null);
		};
	} else S = function() {
		D(R, 0);
	};
	function I(a) {
		O = a;
		N || (N = !0, S());
	}
	function K(a, b) {
		L = D(function() {
			a(exports.unstable_now());
		}, b);
	}
	exports.unstable_IdlePriority = 5;
	exports.unstable_ImmediatePriority = 1;
	exports.unstable_LowPriority = 4;
	exports.unstable_NormalPriority = 3;
	exports.unstable_Profiling = null;
	exports.unstable_UserBlockingPriority = 2;
	exports.unstable_cancelCallback = function(a) {
		a.callback = null;
	};
	exports.unstable_continueExecution = function() {
		A || z || (A = !0, I(J));
	};
	exports.unstable_forceFrameRate = function(a) {
		0 > a || 125 < a ? console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported") : P = 0 < a ? Math.floor(1e3 / a) : 5;
	};
	exports.unstable_getCurrentPriorityLevel = function() {
		return y;
	};
	exports.unstable_getFirstCallbackNode = function() {
		return h(r);
	};
	exports.unstable_next = function(a) {
		switch (y) {
			case 1:
			case 2:
			case 3:
				var b = 3;
				break;
			default: b = y;
		}
		var c = y;
		y = b;
		try {
			return a();
		} finally {
			y = c;
		}
	};
	exports.unstable_pauseExecution = function() {};
	exports.unstable_requestPaint = function() {};
	exports.unstable_runWithPriority = function(a, b) {
		switch (a) {
			case 1:
			case 2:
			case 3:
			case 4:
			case 5: break;
			default: a = 3;
		}
		var c = y;
		y = a;
		try {
			return b();
		} finally {
			y = c;
		}
	};
	exports.unstable_scheduleCallback = function(a, b, c) {
		var d = exports.unstable_now();
		"object" === typeof c && null !== c ? (c = c.delay, c = "number" === typeof c && 0 < c ? d + c : d) : c = d;
		switch (a) {
			case 1:
				var e = -1;
				break;
			case 2:
				e = 250;
				break;
			case 5:
				e = 1073741823;
				break;
			case 4:
				e = 1e4;
				break;
			default: e = 5e3;
		}
		e = c + e;
		a = {
			id: u++,
			callback: b,
			priorityLevel: a,
			startTime: c,
			expirationTime: e,
			sortIndex: -1
		};
		c > d ? (a.sortIndex = c, f(t, a), null === h(r) && a === h(t) && (B ? (E(L), L = -1) : B = !0, K(H, c - d))) : (a.sortIndex = e, f(r, a), A || z || (A = !0, I(J)));
		return a;
	};
	exports.unstable_shouldYield = M;
	exports.unstable_wrapCallback = function(a) {
		var b = y;
		return function() {
			var c = y;
			y = b;
			try {
				return a.apply(this, arguments);
			} finally {
				y = c;
			}
		};
	};
}));
//#endregion
//#region trove/node_modules/.bun/scheduler@0.23.2/node_modules/scheduler/index.js
var require_scheduler = /* @__PURE__ */ __commonJSMin(((exports, module) => {
	module.exports = require_scheduler_production_min();
}));
//#endregion
//#region trove/node_modules/.bun/react-dom@18.3.1+f4eacebf2041cd4f/node_modules/react-dom/cjs/react-dom.production.min.js
/**
* @license React
* react-dom.production.min.js
*
* Copyright (c) Facebook, Inc. and its affiliates.
*
* This source code is licensed under the MIT license found in the
* LICENSE file in the root directory of this source tree.
*/
var require_react_dom_production_min = /* @__PURE__ */ __commonJSMin(((exports) => {
	var aa = require_react();
	var ca = require_scheduler();
	function p(a) {
		for (var b = "https://reactjs.org/docs/error-decoder.html?invariant=" + a, c = 1; c < arguments.length; c++) b += "&args[]=" + encodeURIComponent(arguments[c]);
		return "Minified React error #" + a + "; visit " + b + " for the full message or use the non-minified dev environment for full errors and additional helpful warnings.";
	}
	var da = /* @__PURE__ */ new Set();
	var ea = {};
	function fa(a, b) {
		ha(a, b);
		ha(a + "Capture", b);
	}
	function ha(a, b) {
		ea[a] = b;
		for (a = 0; a < b.length; a++) da.add(b[a]);
	}
	var ia = !("undefined" === typeof window || "undefined" === typeof window.document || "undefined" === typeof window.document.createElement);
	var ja = Object.prototype.hasOwnProperty;
	var ka = /^[:A-Z_a-z\u00C0-\u00D6\u00D8-\u00F6\u00F8-\u02FF\u0370-\u037D\u037F-\u1FFF\u200C-\u200D\u2070-\u218F\u2C00-\u2FEF\u3001-\uD7FF\uF900-\uFDCF\uFDF0-\uFFFD][:A-Z_a-z\u00C0-\u00D6\u00D8-\u00F6\u00F8-\u02FF\u0370-\u037D\u037F-\u1FFF\u200C-\u200D\u2070-\u218F\u2C00-\u2FEF\u3001-\uD7FF\uF900-\uFDCF\uFDF0-\uFFFD\-.0-9\u00B7\u0300-\u036F\u203F-\u2040]*$/;
	var la = {};
	var ma = {};
	function oa(a) {
		if (ja.call(ma, a)) return !0;
		if (ja.call(la, a)) return !1;
		if (ka.test(a)) return ma[a] = !0;
		la[a] = !0;
		return !1;
	}
	function pa(a, b, c, d) {
		if (null !== c && 0 === c.type) return !1;
		switch (typeof b) {
			case "function":
			case "symbol": return !0;
			case "boolean":
				if (d) return !1;
				if (null !== c) return !c.acceptsBooleans;
				a = a.toLowerCase().slice(0, 5);
				return "data-" !== a && "aria-" !== a;
			default: return !1;
		}
	}
	function qa(a, b, c, d) {
		if (null === b || "undefined" === typeof b || pa(a, b, c, d)) return !0;
		if (d) return !1;
		if (null !== c) switch (c.type) {
			case 3: return !b;
			case 4: return !1 === b;
			case 5: return isNaN(b);
			case 6: return isNaN(b) || 1 > b;
		}
		return !1;
	}
	function v(a, b, c, d, e, f, g) {
		this.acceptsBooleans = 2 === b || 3 === b || 4 === b;
		this.attributeName = d;
		this.attributeNamespace = e;
		this.mustUseProperty = c;
		this.propertyName = a;
		this.type = b;
		this.sanitizeURL = f;
		this.removeEmptyString = g;
	}
	var z = {};
	"children dangerouslySetInnerHTML defaultValue defaultChecked innerHTML suppressContentEditableWarning suppressHydrationWarning style".split(" ").forEach(function(a) {
		z[a] = new v(a, 0, !1, a, null, !1, !1);
	});
	[
		["acceptCharset", "accept-charset"],
		["className", "class"],
		["htmlFor", "for"],
		["httpEquiv", "http-equiv"]
	].forEach(function(a) {
		var b = a[0];
		z[b] = new v(b, 1, !1, a[1], null, !1, !1);
	});
	[
		"contentEditable",
		"draggable",
		"spellCheck",
		"value"
	].forEach(function(a) {
		z[a] = new v(a, 2, !1, a.toLowerCase(), null, !1, !1);
	});
	[
		"autoReverse",
		"externalResourcesRequired",
		"focusable",
		"preserveAlpha"
	].forEach(function(a) {
		z[a] = new v(a, 2, !1, a, null, !1, !1);
	});
	"allowFullScreen async autoFocus autoPlay controls default defer disabled disablePictureInPicture disableRemotePlayback formNoValidate hidden loop noModule noValidate open playsInline readOnly required reversed scoped seamless itemScope".split(" ").forEach(function(a) {
		z[a] = new v(a, 3, !1, a.toLowerCase(), null, !1, !1);
	});
	[
		"checked",
		"multiple",
		"muted",
		"selected"
	].forEach(function(a) {
		z[a] = new v(a, 3, !0, a, null, !1, !1);
	});
	["capture", "download"].forEach(function(a) {
		z[a] = new v(a, 4, !1, a, null, !1, !1);
	});
	[
		"cols",
		"rows",
		"size",
		"span"
	].forEach(function(a) {
		z[a] = new v(a, 6, !1, a, null, !1, !1);
	});
	["rowSpan", "start"].forEach(function(a) {
		z[a] = new v(a, 5, !1, a.toLowerCase(), null, !1, !1);
	});
	var ra = /[\-:]([a-z])/g;
	function sa(a) {
		return a[1].toUpperCase();
	}
	"accent-height alignment-baseline arabic-form baseline-shift cap-height clip-path clip-rule color-interpolation color-interpolation-filters color-profile color-rendering dominant-baseline enable-background fill-opacity fill-rule flood-color flood-opacity font-family font-size font-size-adjust font-stretch font-style font-variant font-weight glyph-name glyph-orientation-horizontal glyph-orientation-vertical horiz-adv-x horiz-origin-x image-rendering letter-spacing lighting-color marker-end marker-mid marker-start overline-position overline-thickness paint-order panose-1 pointer-events rendering-intent shape-rendering stop-color stop-opacity strikethrough-position strikethrough-thickness stroke-dasharray stroke-dashoffset stroke-linecap stroke-linejoin stroke-miterlimit stroke-opacity stroke-width text-anchor text-decoration text-rendering underline-position underline-thickness unicode-bidi unicode-range units-per-em v-alphabetic v-hanging v-ideographic v-mathematical vector-effect vert-adv-y vert-origin-x vert-origin-y word-spacing writing-mode xmlns:xlink x-height".split(" ").forEach(function(a) {
		var b = a.replace(ra, sa);
		z[b] = new v(b, 1, !1, a, null, !1, !1);
	});
	"xlink:actuate xlink:arcrole xlink:role xlink:show xlink:title xlink:type".split(" ").forEach(function(a) {
		var b = a.replace(ra, sa);
		z[b] = new v(b, 1, !1, a, "http://www.w3.org/1999/xlink", !1, !1);
	});
	[
		"xml:base",
		"xml:lang",
		"xml:space"
	].forEach(function(a) {
		var b = a.replace(ra, sa);
		z[b] = new v(b, 1, !1, a, "http://www.w3.org/XML/1998/namespace", !1, !1);
	});
	["tabIndex", "crossOrigin"].forEach(function(a) {
		z[a] = new v(a, 1, !1, a.toLowerCase(), null, !1, !1);
	});
	z.xlinkHref = new v("xlinkHref", 1, !1, "xlink:href", "http://www.w3.org/1999/xlink", !0, !1);
	[
		"src",
		"href",
		"action",
		"formAction"
	].forEach(function(a) {
		z[a] = new v(a, 1, !1, a.toLowerCase(), null, !0, !0);
	});
	function ta(a, b, c, d) {
		var e = z.hasOwnProperty(b) ? z[b] : null;
		if (null !== e ? 0 !== e.type : d || !(2 < b.length) || "o" !== b[0] && "O" !== b[0] || "n" !== b[1] && "N" !== b[1]) qa(b, c, e, d) && (c = null), d || null === e ? oa(b) && (null === c ? a.removeAttribute(b) : a.setAttribute(b, "" + c)) : e.mustUseProperty ? a[e.propertyName] = null === c ? 3 === e.type ? !1 : "" : c : (b = e.attributeName, d = e.attributeNamespace, null === c ? a.removeAttribute(b) : (e = e.type, c = 3 === e || 4 === e && !0 === c ? "" : "" + c, d ? a.setAttributeNS(d, b, c) : a.setAttribute(b, c)));
	}
	var ua = aa.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED;
	var va = Symbol.for("react.element");
	var wa = Symbol.for("react.portal");
	var ya = Symbol.for("react.fragment");
	var za = Symbol.for("react.strict_mode");
	var Aa = Symbol.for("react.profiler");
	var Ba = Symbol.for("react.provider");
	var Ca = Symbol.for("react.context");
	var Da = Symbol.for("react.forward_ref");
	var Ea = Symbol.for("react.suspense");
	var Fa = Symbol.for("react.suspense_list");
	var Ga = Symbol.for("react.memo");
	var Ha = Symbol.for("react.lazy");
	var Ia = Symbol.for("react.offscreen");
	var Ja = Symbol.iterator;
	function Ka(a) {
		if (null === a || "object" !== typeof a) return null;
		a = Ja && a[Ja] || a["@@iterator"];
		return "function" === typeof a ? a : null;
	}
	var A = Object.assign;
	var La;
	function Ma(a) {
		if (void 0 === La) try {
			throw Error();
		} catch (c) {
			var b = c.stack.trim().match(/\n( *(at )?)/);
			La = b && b[1] || "";
		}
		return "\n" + La + a;
	}
	var Na = !1;
	function Oa(a, b) {
		if (!a || Na) return "";
		Na = !0;
		var c = Error.prepareStackTrace;
		Error.prepareStackTrace = void 0;
		try {
			if (b) if (b = function() {
				throw Error();
			}, Object.defineProperty(b.prototype, "props", { set: function() {
				throw Error();
			} }), "object" === typeof Reflect && Reflect.construct) {
				try {
					Reflect.construct(b, []);
				} catch (l) {
					var d = l;
				}
				Reflect.construct(a, [], b);
			} else {
				try {
					b.call();
				} catch (l) {
					d = l;
				}
				a.call(b.prototype);
			}
			else {
				try {
					throw Error();
				} catch (l) {
					d = l;
				}
				a();
			}
		} catch (l) {
			if (l && d && "string" === typeof l.stack) {
				for (var e = l.stack.split("\n"), f = d.stack.split("\n"), g = e.length - 1, h = f.length - 1; 1 <= g && 0 <= h && e[g] !== f[h];) h--;
				for (; 1 <= g && 0 <= h; g--, h--) if (e[g] !== f[h]) {
					if (1 !== g || 1 !== h) do
						if (g--, h--, 0 > h || e[g] !== f[h]) {
							var k = "\n" + e[g].replace(" at new ", " at ");
							a.displayName && k.includes("<anonymous>") && (k = k.replace("<anonymous>", a.displayName));
							return k;
						}
					while (1 <= g && 0 <= h);
					break;
				}
			}
		} finally {
			Na = !1, Error.prepareStackTrace = c;
		}
		return (a = a ? a.displayName || a.name : "") ? Ma(a) : "";
	}
	function Pa(a) {
		switch (a.tag) {
			case 5: return Ma(a.type);
			case 16: return Ma("Lazy");
			case 13: return Ma("Suspense");
			case 19: return Ma("SuspenseList");
			case 0:
			case 2:
			case 15: return a = Oa(a.type, !1), a;
			case 11: return a = Oa(a.type.render, !1), a;
			case 1: return a = Oa(a.type, !0), a;
			default: return "";
		}
	}
	function Qa(a) {
		if (null == a) return null;
		if ("function" === typeof a) return a.displayName || a.name || null;
		if ("string" === typeof a) return a;
		switch (a) {
			case ya: return "Fragment";
			case wa: return "Portal";
			case Aa: return "Profiler";
			case za: return "StrictMode";
			case Ea: return "Suspense";
			case Fa: return "SuspenseList";
		}
		if ("object" === typeof a) switch (a.$$typeof) {
			case Ca: return (a.displayName || "Context") + ".Consumer";
			case Ba: return (a._context.displayName || "Context") + ".Provider";
			case Da:
				var b = a.render;
				a = a.displayName;
				a || (a = b.displayName || b.name || "", a = "" !== a ? "ForwardRef(" + a + ")" : "ForwardRef");
				return a;
			case Ga: return b = a.displayName || null, null !== b ? b : Qa(a.type) || "Memo";
			case Ha:
				b = a._payload;
				a = a._init;
				try {
					return Qa(a(b));
				} catch (c) {}
		}
		return null;
	}
	function Ra(a) {
		var b = a.type;
		switch (a.tag) {
			case 24: return "Cache";
			case 9: return (b.displayName || "Context") + ".Consumer";
			case 10: return (b._context.displayName || "Context") + ".Provider";
			case 18: return "DehydratedFragment";
			case 11: return a = b.render, a = a.displayName || a.name || "", b.displayName || ("" !== a ? "ForwardRef(" + a + ")" : "ForwardRef");
			case 7: return "Fragment";
			case 5: return b;
			case 4: return "Portal";
			case 3: return "Root";
			case 6: return "Text";
			case 16: return Qa(b);
			case 8: return b === za ? "StrictMode" : "Mode";
			case 22: return "Offscreen";
			case 12: return "Profiler";
			case 21: return "Scope";
			case 13: return "Suspense";
			case 19: return "SuspenseList";
			case 25: return "TracingMarker";
			case 1:
			case 0:
			case 17:
			case 2:
			case 14:
			case 15:
				if ("function" === typeof b) return b.displayName || b.name || null;
				if ("string" === typeof b) return b;
		}
		return null;
	}
	function Sa(a) {
		switch (typeof a) {
			case "boolean":
			case "number":
			case "string":
			case "undefined": return a;
			case "object": return a;
			default: return "";
		}
	}
	function Ta(a) {
		var b = a.type;
		return (a = a.nodeName) && "input" === a.toLowerCase() && ("checkbox" === b || "radio" === b);
	}
	function Ua(a) {
		var b = Ta(a) ? "checked" : "value", c = Object.getOwnPropertyDescriptor(a.constructor.prototype, b), d = "" + a[b];
		if (!a.hasOwnProperty(b) && "undefined" !== typeof c && "function" === typeof c.get && "function" === typeof c.set) {
			var e = c.get, f = c.set;
			Object.defineProperty(a, b, {
				configurable: !0,
				get: function() {
					return e.call(this);
				},
				set: function(a) {
					d = "" + a;
					f.call(this, a);
				}
			});
			Object.defineProperty(a, b, { enumerable: c.enumerable });
			return {
				getValue: function() {
					return d;
				},
				setValue: function(a) {
					d = "" + a;
				},
				stopTracking: function() {
					a._valueTracker = null;
					delete a[b];
				}
			};
		}
	}
	function Va(a) {
		a._valueTracker || (a._valueTracker = Ua(a));
	}
	function Wa(a) {
		if (!a) return !1;
		var b = a._valueTracker;
		if (!b) return !0;
		var c = b.getValue();
		var d = "";
		a && (d = Ta(a) ? a.checked ? "true" : "false" : a.value);
		a = d;
		return a !== c ? (b.setValue(a), !0) : !1;
	}
	function Xa(a) {
		a = a || ("undefined" !== typeof document ? document : void 0);
		if ("undefined" === typeof a) return null;
		try {
			return a.activeElement || a.body;
		} catch (b) {
			return a.body;
		}
	}
	function Ya(a, b) {
		var c = b.checked;
		return A({}, b, {
			defaultChecked: void 0,
			defaultValue: void 0,
			value: void 0,
			checked: null != c ? c : a._wrapperState.initialChecked
		});
	}
	function Za(a, b) {
		var c = null == b.defaultValue ? "" : b.defaultValue, d = null != b.checked ? b.checked : b.defaultChecked;
		c = Sa(null != b.value ? b.value : c);
		a._wrapperState = {
			initialChecked: d,
			initialValue: c,
			controlled: "checkbox" === b.type || "radio" === b.type ? null != b.checked : null != b.value
		};
	}
	function ab(a, b) {
		b = b.checked;
		null != b && ta(a, "checked", b, !1);
	}
	function bb(a, b) {
		ab(a, b);
		var c = Sa(b.value), d = b.type;
		if (null != c) if ("number" === d) {
			if (0 === c && "" === a.value || a.value != c) a.value = "" + c;
		} else a.value !== "" + c && (a.value = "" + c);
		else if ("submit" === d || "reset" === d) {
			a.removeAttribute("value");
			return;
		}
		b.hasOwnProperty("value") ? cb(a, b.type, c) : b.hasOwnProperty("defaultValue") && cb(a, b.type, Sa(b.defaultValue));
		null == b.checked && null != b.defaultChecked && (a.defaultChecked = !!b.defaultChecked);
	}
	function db(a, b, c) {
		if (b.hasOwnProperty("value") || b.hasOwnProperty("defaultValue")) {
			var d = b.type;
			if (!("submit" !== d && "reset" !== d || void 0 !== b.value && null !== b.value)) return;
			b = "" + a._wrapperState.initialValue;
			c || b === a.value || (a.value = b);
			a.defaultValue = b;
		}
		c = a.name;
		"" !== c && (a.name = "");
		a.defaultChecked = !!a._wrapperState.initialChecked;
		"" !== c && (a.name = c);
	}
	function cb(a, b, c) {
		if ("number" !== b || Xa(a.ownerDocument) !== a) null == c ? a.defaultValue = "" + a._wrapperState.initialValue : a.defaultValue !== "" + c && (a.defaultValue = "" + c);
	}
	var eb = Array.isArray;
	function fb(a, b, c, d) {
		a = a.options;
		if (b) {
			b = {};
			for (var e = 0; e < c.length; e++) b["$" + c[e]] = !0;
			for (c = 0; c < a.length; c++) e = b.hasOwnProperty("$" + a[c].value), a[c].selected !== e && (a[c].selected = e), e && d && (a[c].defaultSelected = !0);
		} else {
			c = "" + Sa(c);
			b = null;
			for (e = 0; e < a.length; e++) {
				if (a[e].value === c) {
					a[e].selected = !0;
					d && (a[e].defaultSelected = !0);
					return;
				}
				null !== b || a[e].disabled || (b = a[e]);
			}
			null !== b && (b.selected = !0);
		}
	}
	function gb(a, b) {
		if (null != b.dangerouslySetInnerHTML) throw Error(p(91));
		return A({}, b, {
			value: void 0,
			defaultValue: void 0,
			children: "" + a._wrapperState.initialValue
		});
	}
	function hb(a, b) {
		var c = b.value;
		if (null == c) {
			c = b.children;
			b = b.defaultValue;
			if (null != c) {
				if (null != b) throw Error(p(92));
				if (eb(c)) {
					if (1 < c.length) throw Error(p(93));
					c = c[0];
				}
				b = c;
			}
			b ??= "";
			c = b;
		}
		a._wrapperState = { initialValue: Sa(c) };
	}
	function ib(a, b) {
		var c = Sa(b.value), d = Sa(b.defaultValue);
		null != c && (c = "" + c, c !== a.value && (a.value = c), null == b.defaultValue && a.defaultValue !== c && (a.defaultValue = c));
		null != d && (a.defaultValue = "" + d);
	}
	function jb(a) {
		var b = a.textContent;
		b === a._wrapperState.initialValue && "" !== b && null !== b && (a.value = b);
	}
	function kb(a) {
		switch (a) {
			case "svg": return "http://www.w3.org/2000/svg";
			case "math": return "http://www.w3.org/1998/Math/MathML";
			default: return "http://www.w3.org/1999/xhtml";
		}
	}
	function lb(a, b) {
		return null == a || "http://www.w3.org/1999/xhtml" === a ? kb(b) : "http://www.w3.org/2000/svg" === a && "foreignObject" === b ? "http://www.w3.org/1999/xhtml" : a;
	}
	var mb;
	var nb = function(a) {
		return "undefined" !== typeof MSApp && MSApp.execUnsafeLocalFunction ? function(b, c, d, e) {
			MSApp.execUnsafeLocalFunction(function() {
				return a(b, c, d, e);
			});
		} : a;
	}(function(a, b) {
		if ("http://www.w3.org/2000/svg" !== a.namespaceURI || "innerHTML" in a) a.innerHTML = b;
		else {
			mb = mb || document.createElement("div");
			mb.innerHTML = "<svg>" + b.valueOf().toString() + "</svg>";
			for (b = mb.firstChild; a.firstChild;) a.removeChild(a.firstChild);
			for (; b.firstChild;) a.appendChild(b.firstChild);
		}
	});
	function ob(a, b) {
		if (b) {
			var c = a.firstChild;
			if (c && c === a.lastChild && 3 === c.nodeType) {
				c.nodeValue = b;
				return;
			}
		}
		a.textContent = b;
	}
	var pb = {
		animationIterationCount: !0,
		aspectRatio: !0,
		borderImageOutset: !0,
		borderImageSlice: !0,
		borderImageWidth: !0,
		boxFlex: !0,
		boxFlexGroup: !0,
		boxOrdinalGroup: !0,
		columnCount: !0,
		columns: !0,
		flex: !0,
		flexGrow: !0,
		flexPositive: !0,
		flexShrink: !0,
		flexNegative: !0,
		flexOrder: !0,
		gridArea: !0,
		gridRow: !0,
		gridRowEnd: !0,
		gridRowSpan: !0,
		gridRowStart: !0,
		gridColumn: !0,
		gridColumnEnd: !0,
		gridColumnSpan: !0,
		gridColumnStart: !0,
		fontWeight: !0,
		lineClamp: !0,
		lineHeight: !0,
		opacity: !0,
		order: !0,
		orphans: !0,
		tabSize: !0,
		widows: !0,
		zIndex: !0,
		zoom: !0,
		fillOpacity: !0,
		floodOpacity: !0,
		stopOpacity: !0,
		strokeDasharray: !0,
		strokeDashoffset: !0,
		strokeMiterlimit: !0,
		strokeOpacity: !0,
		strokeWidth: !0
	};
	var qb = [
		"Webkit",
		"ms",
		"Moz",
		"O"
	];
	Object.keys(pb).forEach(function(a) {
		qb.forEach(function(b) {
			b = b + a.charAt(0).toUpperCase() + a.substring(1);
			pb[b] = pb[a];
		});
	});
	function rb(a, b, c) {
		return null == b || "boolean" === typeof b || "" === b ? "" : c || "number" !== typeof b || 0 === b || pb.hasOwnProperty(a) && pb[a] ? ("" + b).trim() : b + "px";
	}
	function sb(a, b) {
		a = a.style;
		for (var c in b) if (b.hasOwnProperty(c)) {
			var d = 0 === c.indexOf("--"), e = rb(c, b[c], d);
			"float" === c && (c = "cssFloat");
			d ? a.setProperty(c, e) : a[c] = e;
		}
	}
	var tb = A({ menuitem: !0 }, {
		area: !0,
		base: !0,
		br: !0,
		col: !0,
		embed: !0,
		hr: !0,
		img: !0,
		input: !0,
		keygen: !0,
		link: !0,
		meta: !0,
		param: !0,
		source: !0,
		track: !0,
		wbr: !0
	});
	function ub(a, b) {
		if (b) {
			if (tb[a] && (null != b.children || null != b.dangerouslySetInnerHTML)) throw Error(p(137, a));
			if (null != b.dangerouslySetInnerHTML) {
				if (null != b.children) throw Error(p(60));
				if ("object" !== typeof b.dangerouslySetInnerHTML || !("__html" in b.dangerouslySetInnerHTML)) throw Error(p(61));
			}
			if (null != b.style && "object" !== typeof b.style) throw Error(p(62));
		}
	}
	function vb(a, b) {
		if (-1 === a.indexOf("-")) return "string" === typeof b.is;
		switch (a) {
			case "annotation-xml":
			case "color-profile":
			case "font-face":
			case "font-face-src":
			case "font-face-uri":
			case "font-face-format":
			case "font-face-name":
			case "missing-glyph": return !1;
			default: return !0;
		}
	}
	var wb = null;
	function xb(a) {
		a = a.target || a.srcElement || window;
		a.correspondingUseElement && (a = a.correspondingUseElement);
		return 3 === a.nodeType ? a.parentNode : a;
	}
	var yb = null;
	var zb = null;
	var Ab = null;
	function Bb(a) {
		if (a = Cb(a)) {
			if ("function" !== typeof yb) throw Error(p(280));
			var b = a.stateNode;
			b && (b = Db(b), yb(a.stateNode, a.type, b));
		}
	}
	function Eb(a) {
		zb ? Ab ? Ab.push(a) : Ab = [a] : zb = a;
	}
	function Fb() {
		if (zb) {
			var a = zb, b = Ab;
			Ab = zb = null;
			Bb(a);
			if (b) for (a = 0; a < b.length; a++) Bb(b[a]);
		}
	}
	function Gb(a, b) {
		return a(b);
	}
	function Hb() {}
	var Ib = !1;
	function Jb(a, b, c) {
		if (Ib) return a(b, c);
		Ib = !0;
		try {
			return Gb(a, b, c);
		} finally {
			if (Ib = !1, null !== zb || null !== Ab) Hb(), Fb();
		}
	}
	function Kb(a, b) {
		var c = a.stateNode;
		if (null === c) return null;
		var d = Db(c);
		if (null === d) return null;
		c = d[b];
		a: switch (b) {
			case "onClick":
			case "onClickCapture":
			case "onDoubleClick":
			case "onDoubleClickCapture":
			case "onMouseDown":
			case "onMouseDownCapture":
			case "onMouseMove":
			case "onMouseMoveCapture":
			case "onMouseUp":
			case "onMouseUpCapture":
			case "onMouseEnter":
				(d = !d.disabled) || (a = a.type, d = !("button" === a || "input" === a || "select" === a || "textarea" === a));
				a = !d;
				break a;
			default: a = !1;
		}
		if (a) return null;
		if (c && "function" !== typeof c) throw Error(p(231, b, typeof c));
		return c;
	}
	var Lb = !1;
	if (ia) try {
		var Mb = {};
		Object.defineProperty(Mb, "passive", { get: function() {
			Lb = !0;
		} });
		window.addEventListener("test", Mb, Mb);
		window.removeEventListener("test", Mb, Mb);
	} catch (a) {
		Lb = !1;
	}
	function Nb(a, b, c, d, e, f, g, h, k) {
		var l = Array.prototype.slice.call(arguments, 3);
		try {
			b.apply(c, l);
		} catch (m) {
			this.onError(m);
		}
	}
	var Ob = !1;
	var Pb = null;
	var Qb = !1;
	var Rb = null;
	var Sb = { onError: function(a) {
		Ob = !0;
		Pb = a;
	} };
	function Tb(a, b, c, d, e, f, g, h, k) {
		Ob = !1;
		Pb = null;
		Nb.apply(Sb, arguments);
	}
	function Ub(a, b, c, d, e, f, g, h, k) {
		Tb.apply(this, arguments);
		if (Ob) {
			if (Ob) {
				var l = Pb;
				Ob = !1;
				Pb = null;
			} else throw Error(p(198));
			Qb || (Qb = !0, Rb = l);
		}
	}
	function Vb(a) {
		var b = a, c = a;
		if (a.alternate) for (; b.return;) b = b.return;
		else {
			a = b;
			do
				b = a, 0 !== (b.flags & 4098) && (c = b.return), a = b.return;
			while (a);
		}
		return 3 === b.tag ? c : null;
	}
	function Wb(a) {
		if (13 === a.tag) {
			var b = a.memoizedState;
			null === b && (a = a.alternate, null !== a && (b = a.memoizedState));
			if (null !== b) return b.dehydrated;
		}
		return null;
	}
	function Xb(a) {
		if (Vb(a) !== a) throw Error(p(188));
	}
	function Yb(a) {
		var b = a.alternate;
		if (!b) {
			b = Vb(a);
			if (null === b) throw Error(p(188));
			return b !== a ? null : a;
		}
		for (var c = a, d = b;;) {
			var e = c.return;
			if (null === e) break;
			var f = e.alternate;
			if (null === f) {
				d = e.return;
				if (null !== d) {
					c = d;
					continue;
				}
				break;
			}
			if (e.child === f.child) {
				for (f = e.child; f;) {
					if (f === c) return Xb(e), a;
					if (f === d) return Xb(e), b;
					f = f.sibling;
				}
				throw Error(p(188));
			}
			if (c.return !== d.return) c = e, d = f;
			else {
				for (var g = !1, h = e.child; h;) {
					if (h === c) {
						g = !0;
						c = e;
						d = f;
						break;
					}
					if (h === d) {
						g = !0;
						d = e;
						c = f;
						break;
					}
					h = h.sibling;
				}
				if (!g) {
					for (h = f.child; h;) {
						if (h === c) {
							g = !0;
							c = f;
							d = e;
							break;
						}
						if (h === d) {
							g = !0;
							d = f;
							c = e;
							break;
						}
						h = h.sibling;
					}
					if (!g) throw Error(p(189));
				}
			}
			if (c.alternate !== d) throw Error(p(190));
		}
		if (3 !== c.tag) throw Error(p(188));
		return c.stateNode.current === c ? a : b;
	}
	function Zb(a) {
		a = Yb(a);
		return null !== a ? $b(a) : null;
	}
	function $b(a) {
		if (5 === a.tag || 6 === a.tag) return a;
		for (a = a.child; null !== a;) {
			var b = $b(a);
			if (null !== b) return b;
			a = a.sibling;
		}
		return null;
	}
	var ac = ca.unstable_scheduleCallback;
	var bc = ca.unstable_cancelCallback;
	var cc = ca.unstable_shouldYield;
	var dc = ca.unstable_requestPaint;
	var B = ca.unstable_now;
	var ec = ca.unstable_getCurrentPriorityLevel;
	var fc = ca.unstable_ImmediatePriority;
	var gc = ca.unstable_UserBlockingPriority;
	var hc = ca.unstable_NormalPriority;
	var ic = ca.unstable_LowPriority;
	var jc = ca.unstable_IdlePriority;
	var kc = null;
	var lc = null;
	function mc(a) {
		if (lc && "function" === typeof lc.onCommitFiberRoot) try {
			lc.onCommitFiberRoot(kc, a, void 0, 128 === (a.current.flags & 128));
		} catch (b) {}
	}
	var oc = Math.clz32 ? Math.clz32 : nc;
	var pc = Math.log;
	var qc = Math.LN2;
	function nc(a) {
		a >>>= 0;
		return 0 === a ? 32 : 31 - (pc(a) / qc | 0) | 0;
	}
	var rc = 64;
	var sc = 4194304;
	function tc(a) {
		switch (a & -a) {
			case 1: return 1;
			case 2: return 2;
			case 4: return 4;
			case 8: return 8;
			case 16: return 16;
			case 32: return 32;
			case 64:
			case 128:
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072:
			case 262144:
			case 524288:
			case 1048576:
			case 2097152: return a & 4194240;
			case 4194304:
			case 8388608:
			case 16777216:
			case 33554432:
			case 67108864: return a & 130023424;
			case 134217728: return 134217728;
			case 268435456: return 268435456;
			case 536870912: return 536870912;
			case 1073741824: return 1073741824;
			default: return a;
		}
	}
	function uc(a, b) {
		var c = a.pendingLanes;
		if (0 === c) return 0;
		var d = 0, e = a.suspendedLanes, f = a.pingedLanes, g = c & 268435455;
		if (0 !== g) {
			var h = g & ~e;
			0 !== h ? d = tc(h) : (f &= g, 0 !== f && (d = tc(f)));
		} else g = c & ~e, 0 !== g ? d = tc(g) : 0 !== f && (d = tc(f));
		if (0 === d) return 0;
		if (0 !== b && b !== d && 0 === (b & e) && (e = d & -d, f = b & -b, e >= f || 16 === e && 0 !== (f & 4194240))) return b;
		0 !== (d & 4) && (d |= c & 16);
		b = a.entangledLanes;
		if (0 !== b) for (a = a.entanglements, b &= d; 0 < b;) c = 31 - oc(b), e = 1 << c, d |= a[c], b &= ~e;
		return d;
	}
	function vc(a, b) {
		switch (a) {
			case 1:
			case 2:
			case 4: return b + 250;
			case 8:
			case 16:
			case 32:
			case 64:
			case 128:
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072:
			case 262144:
			case 524288:
			case 1048576:
			case 2097152: return b + 5e3;
			case 4194304:
			case 8388608:
			case 16777216:
			case 33554432:
			case 67108864: return -1;
			case 134217728:
			case 268435456:
			case 536870912:
			case 1073741824: return -1;
			default: return -1;
		}
	}
	function wc(a, b) {
		for (var c = a.suspendedLanes, d = a.pingedLanes, e = a.expirationTimes, f = a.pendingLanes; 0 < f;) {
			var g = 31 - oc(f), h = 1 << g, k = e[g];
			if (-1 === k) {
				if (0 === (h & c) || 0 !== (h & d)) e[g] = vc(h, b);
			} else k <= b && (a.expiredLanes |= h);
			f &= ~h;
		}
	}
	function xc(a) {
		a = a.pendingLanes & -1073741825;
		return 0 !== a ? a : a & 1073741824 ? 1073741824 : 0;
	}
	function yc() {
		var a = rc;
		rc <<= 1;
		0 === (rc & 4194240) && (rc = 64);
		return a;
	}
	function zc(a) {
		for (var b = [], c = 0; 31 > c; c++) b.push(a);
		return b;
	}
	function Ac(a, b, c) {
		a.pendingLanes |= b;
		536870912 !== b && (a.suspendedLanes = 0, a.pingedLanes = 0);
		a = a.eventTimes;
		b = 31 - oc(b);
		a[b] = c;
	}
	function Bc(a, b) {
		var c = a.pendingLanes & ~b;
		a.pendingLanes = b;
		a.suspendedLanes = 0;
		a.pingedLanes = 0;
		a.expiredLanes &= b;
		a.mutableReadLanes &= b;
		a.entangledLanes &= b;
		b = a.entanglements;
		var d = a.eventTimes;
		for (a = a.expirationTimes; 0 < c;) {
			var e = 31 - oc(c), f = 1 << e;
			b[e] = 0;
			d[e] = -1;
			a[e] = -1;
			c &= ~f;
		}
	}
	function Cc(a, b) {
		var c = a.entangledLanes |= b;
		for (a = a.entanglements; c;) {
			var d = 31 - oc(c), e = 1 << d;
			e & b | a[d] & b && (a[d] |= b);
			c &= ~e;
		}
	}
	var C = 0;
	function Dc(a) {
		a &= -a;
		return 1 < a ? 4 < a ? 0 !== (a & 268435455) ? 16 : 536870912 : 4 : 1;
	}
	var Ec;
	var Fc;
	var Gc;
	var Hc;
	var Ic;
	var Jc = !1;
	var Kc = [];
	var Lc = null;
	var Mc = null;
	var Nc = null;
	var Oc = /* @__PURE__ */ new Map();
	var Pc = /* @__PURE__ */ new Map();
	var Qc = [];
	var Rc = "mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset submit".split(" ");
	function Sc(a, b) {
		switch (a) {
			case "focusin":
			case "focusout":
				Lc = null;
				break;
			case "dragenter":
			case "dragleave":
				Mc = null;
				break;
			case "mouseover":
			case "mouseout":
				Nc = null;
				break;
			case "pointerover":
			case "pointerout":
				Oc.delete(b.pointerId);
				break;
			case "gotpointercapture":
			case "lostpointercapture": Pc.delete(b.pointerId);
		}
	}
	function Tc(a, b, c, d, e, f) {
		if (null === a || a.nativeEvent !== f) return a = {
			blockedOn: b,
			domEventName: c,
			eventSystemFlags: d,
			nativeEvent: f,
			targetContainers: [e]
		}, null !== b && (b = Cb(b), null !== b && Fc(b)), a;
		a.eventSystemFlags |= d;
		b = a.targetContainers;
		null !== e && -1 === b.indexOf(e) && b.push(e);
		return a;
	}
	function Uc(a, b, c, d, e) {
		switch (b) {
			case "focusin": return Lc = Tc(Lc, a, b, c, d, e), !0;
			case "dragenter": return Mc = Tc(Mc, a, b, c, d, e), !0;
			case "mouseover": return Nc = Tc(Nc, a, b, c, d, e), !0;
			case "pointerover":
				var f = e.pointerId;
				Oc.set(f, Tc(Oc.get(f) || null, a, b, c, d, e));
				return !0;
			case "gotpointercapture": return f = e.pointerId, Pc.set(f, Tc(Pc.get(f) || null, a, b, c, d, e)), !0;
		}
		return !1;
	}
	function Vc(a) {
		var b = Wc(a.target);
		if (null !== b) {
			var c = Vb(b);
			if (null !== c) {
				if (b = c.tag, 13 === b) {
					if (b = Wb(c), null !== b) {
						a.blockedOn = b;
						Ic(a.priority, function() {
							Gc(c);
						});
						return;
					}
				} else if (3 === b && c.stateNode.current.memoizedState.isDehydrated) {
					a.blockedOn = 3 === c.tag ? c.stateNode.containerInfo : null;
					return;
				}
			}
		}
		a.blockedOn = null;
	}
	function Xc(a) {
		if (null !== a.blockedOn) return !1;
		for (var b = a.targetContainers; 0 < b.length;) {
			var c = Yc(a.domEventName, a.eventSystemFlags, b[0], a.nativeEvent);
			if (null === c) {
				c = a.nativeEvent;
				var d = new c.constructor(c.type, c);
				wb = d;
				c.target.dispatchEvent(d);
				wb = null;
			} else return b = Cb(c), null !== b && Fc(b), a.blockedOn = c, !1;
			b.shift();
		}
		return !0;
	}
	function Zc(a, b, c) {
		Xc(a) && c.delete(b);
	}
	function $c() {
		Jc = !1;
		null !== Lc && Xc(Lc) && (Lc = null);
		null !== Mc && Xc(Mc) && (Mc = null);
		null !== Nc && Xc(Nc) && (Nc = null);
		Oc.forEach(Zc);
		Pc.forEach(Zc);
	}
	function ad(a, b) {
		a.blockedOn === b && (a.blockedOn = null, Jc || (Jc = !0, ca.unstable_scheduleCallback(ca.unstable_NormalPriority, $c)));
	}
	function bd(a) {
		function b(b) {
			return ad(b, a);
		}
		if (0 < Kc.length) {
			ad(Kc[0], a);
			for (var c = 1; c < Kc.length; c++) {
				var d = Kc[c];
				d.blockedOn === a && (d.blockedOn = null);
			}
		}
		null !== Lc && ad(Lc, a);
		null !== Mc && ad(Mc, a);
		null !== Nc && ad(Nc, a);
		Oc.forEach(b);
		Pc.forEach(b);
		for (c = 0; c < Qc.length; c++) d = Qc[c], d.blockedOn === a && (d.blockedOn = null);
		for (; 0 < Qc.length && (c = Qc[0], null === c.blockedOn);) Vc(c), null === c.blockedOn && Qc.shift();
	}
	var cd = ua.ReactCurrentBatchConfig;
	var dd = !0;
	function ed(a, b, c, d) {
		var e = C, f = cd.transition;
		cd.transition = null;
		try {
			C = 1, fd(a, b, c, d);
		} finally {
			C = e, cd.transition = f;
		}
	}
	function gd(a, b, c, d) {
		var e = C, f = cd.transition;
		cd.transition = null;
		try {
			C = 4, fd(a, b, c, d);
		} finally {
			C = e, cd.transition = f;
		}
	}
	function fd(a, b, c, d) {
		if (dd) {
			var e = Yc(a, b, c, d);
			if (null === e) hd(a, b, d, id, c), Sc(a, d);
			else if (Uc(e, a, b, c, d)) d.stopPropagation();
			else if (Sc(a, d), b & 4 && -1 < Rc.indexOf(a)) {
				for (; null !== e;) {
					var f = Cb(e);
					null !== f && Ec(f);
					f = Yc(a, b, c, d);
					null === f && hd(a, b, d, id, c);
					if (f === e) break;
					e = f;
				}
				null !== e && d.stopPropagation();
			} else hd(a, b, d, null, c);
		}
	}
	var id = null;
	function Yc(a, b, c, d) {
		id = null;
		a = xb(d);
		a = Wc(a);
		if (null !== a) if (b = Vb(a), null === b) a = null;
		else if (c = b.tag, 13 === c) {
			a = Wb(b);
			if (null !== a) return a;
			a = null;
		} else if (3 === c) {
			if (b.stateNode.current.memoizedState.isDehydrated) return 3 === b.tag ? b.stateNode.containerInfo : null;
			a = null;
		} else b !== a && (a = null);
		id = a;
		return null;
	}
	function jd(a) {
		switch (a) {
			case "cancel":
			case "click":
			case "close":
			case "contextmenu":
			case "copy":
			case "cut":
			case "auxclick":
			case "dblclick":
			case "dragend":
			case "dragstart":
			case "drop":
			case "focusin":
			case "focusout":
			case "input":
			case "invalid":
			case "keydown":
			case "keypress":
			case "keyup":
			case "mousedown":
			case "mouseup":
			case "paste":
			case "pause":
			case "play":
			case "pointercancel":
			case "pointerdown":
			case "pointerup":
			case "ratechange":
			case "reset":
			case "resize":
			case "seeked":
			case "submit":
			case "touchcancel":
			case "touchend":
			case "touchstart":
			case "volumechange":
			case "change":
			case "selectionchange":
			case "textInput":
			case "compositionstart":
			case "compositionend":
			case "compositionupdate":
			case "beforeblur":
			case "afterblur":
			case "beforeinput":
			case "blur":
			case "fullscreenchange":
			case "focus":
			case "hashchange":
			case "popstate":
			case "select":
			case "selectstart": return 1;
			case "drag":
			case "dragenter":
			case "dragexit":
			case "dragleave":
			case "dragover":
			case "mousemove":
			case "mouseout":
			case "mouseover":
			case "pointermove":
			case "pointerout":
			case "pointerover":
			case "scroll":
			case "toggle":
			case "touchmove":
			case "wheel":
			case "mouseenter":
			case "mouseleave":
			case "pointerenter":
			case "pointerleave": return 4;
			case "message": switch (ec()) {
				case fc: return 1;
				case gc: return 4;
				case hc:
				case ic: return 16;
				case jc: return 536870912;
				default: return 16;
			}
			default: return 16;
		}
	}
	var kd = null;
	var ld = null;
	var md = null;
	function nd() {
		if (md) return md;
		var a, b = ld, c = b.length, d, e = "value" in kd ? kd.value : kd.textContent, f = e.length;
		for (a = 0; a < c && b[a] === e[a]; a++);
		var g = c - a;
		for (d = 1; d <= g && b[c - d] === e[f - d]; d++);
		return md = e.slice(a, 1 < d ? 1 - d : void 0);
	}
	function od(a) {
		var b = a.keyCode;
		"charCode" in a ? (a = a.charCode, 0 === a && 13 === b && (a = 13)) : a = b;
		10 === a && (a = 13);
		return 32 <= a || 13 === a ? a : 0;
	}
	function pd() {
		return !0;
	}
	function qd() {
		return !1;
	}
	function rd(a) {
		function b(b, d, e, f, g) {
			this._reactName = b;
			this._targetInst = e;
			this.type = d;
			this.nativeEvent = f;
			this.target = g;
			this.currentTarget = null;
			for (var c in a) a.hasOwnProperty(c) && (b = a[c], this[c] = b ? b(f) : f[c]);
			this.isDefaultPrevented = (null != f.defaultPrevented ? f.defaultPrevented : !1 === f.returnValue) ? pd : qd;
			this.isPropagationStopped = qd;
			return this;
		}
		A(b.prototype, {
			preventDefault: function() {
				this.defaultPrevented = !0;
				var a = this.nativeEvent;
				a && (a.preventDefault ? a.preventDefault() : "unknown" !== typeof a.returnValue && (a.returnValue = !1), this.isDefaultPrevented = pd);
			},
			stopPropagation: function() {
				var a = this.nativeEvent;
				a && (a.stopPropagation ? a.stopPropagation() : "unknown" !== typeof a.cancelBubble && (a.cancelBubble = !0), this.isPropagationStopped = pd);
			},
			persist: function() {},
			isPersistent: pd
		});
		return b;
	}
	var sd = {
		eventPhase: 0,
		bubbles: 0,
		cancelable: 0,
		timeStamp: function(a) {
			return a.timeStamp || Date.now();
		},
		defaultPrevented: 0,
		isTrusted: 0
	};
	var td = rd(sd);
	var ud = A({}, sd, {
		view: 0,
		detail: 0
	});
	var vd = rd(ud);
	var wd;
	var xd;
	var yd;
	var Ad = A({}, ud, {
		screenX: 0,
		screenY: 0,
		clientX: 0,
		clientY: 0,
		pageX: 0,
		pageY: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		getModifierState: zd,
		button: 0,
		buttons: 0,
		relatedTarget: function(a) {
			return void 0 === a.relatedTarget ? a.fromElement === a.srcElement ? a.toElement : a.fromElement : a.relatedTarget;
		},
		movementX: function(a) {
			if ("movementX" in a) return a.movementX;
			a !== yd && (yd && "mousemove" === a.type ? (wd = a.screenX - yd.screenX, xd = a.screenY - yd.screenY) : xd = wd = 0, yd = a);
			return wd;
		},
		movementY: function(a) {
			return "movementY" in a ? a.movementY : xd;
		}
	});
	var Bd = rd(Ad);
	var Dd = rd(A({}, Ad, { dataTransfer: 0 }));
	var Fd = rd(A({}, ud, { relatedTarget: 0 }));
	var Hd = rd(A({}, sd, {
		animationName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	}));
	var Jd = rd(A({}, sd, { clipboardData: function(a) {
		return "clipboardData" in a ? a.clipboardData : window.clipboardData;
	} }));
	var Ld = rd(A({}, sd, { data: 0 }));
	var Md = {
		Esc: "Escape",
		Spacebar: " ",
		Left: "ArrowLeft",
		Up: "ArrowUp",
		Right: "ArrowRight",
		Down: "ArrowDown",
		Del: "Delete",
		Win: "OS",
		Menu: "ContextMenu",
		Apps: "ContextMenu",
		Scroll: "ScrollLock",
		MozPrintableKey: "Unidentified"
	};
	var Nd = {
		8: "Backspace",
		9: "Tab",
		12: "Clear",
		13: "Enter",
		16: "Shift",
		17: "Control",
		18: "Alt",
		19: "Pause",
		20: "CapsLock",
		27: "Escape",
		32: " ",
		33: "PageUp",
		34: "PageDown",
		35: "End",
		36: "Home",
		37: "ArrowLeft",
		38: "ArrowUp",
		39: "ArrowRight",
		40: "ArrowDown",
		45: "Insert",
		46: "Delete",
		112: "F1",
		113: "F2",
		114: "F3",
		115: "F4",
		116: "F5",
		117: "F6",
		118: "F7",
		119: "F8",
		120: "F9",
		121: "F10",
		122: "F11",
		123: "F12",
		144: "NumLock",
		145: "ScrollLock",
		224: "Meta"
	};
	var Od = {
		Alt: "altKey",
		Control: "ctrlKey",
		Meta: "metaKey",
		Shift: "shiftKey"
	};
	function Pd(a) {
		var b = this.nativeEvent;
		return b.getModifierState ? b.getModifierState(a) : (a = Od[a]) ? !!b[a] : !1;
	}
	function zd() {
		return Pd;
	}
	var Rd = rd(A({}, ud, {
		key: function(a) {
			if (a.key) {
				var b = Md[a.key] || a.key;
				if ("Unidentified" !== b) return b;
			}
			return "keypress" === a.type ? (a = od(a), 13 === a ? "Enter" : String.fromCharCode(a)) : "keydown" === a.type || "keyup" === a.type ? Nd[a.keyCode] || "Unidentified" : "";
		},
		code: 0,
		location: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		repeat: 0,
		locale: 0,
		getModifierState: zd,
		charCode: function(a) {
			return "keypress" === a.type ? od(a) : 0;
		},
		keyCode: function(a) {
			return "keydown" === a.type || "keyup" === a.type ? a.keyCode : 0;
		},
		which: function(a) {
			return "keypress" === a.type ? od(a) : "keydown" === a.type || "keyup" === a.type ? a.keyCode : 0;
		}
	}));
	var Td = rd(A({}, Ad, {
		pointerId: 0,
		width: 0,
		height: 0,
		pressure: 0,
		tangentialPressure: 0,
		tiltX: 0,
		tiltY: 0,
		twist: 0,
		pointerType: 0,
		isPrimary: 0
	}));
	var Vd = rd(A({}, ud, {
		touches: 0,
		targetTouches: 0,
		changedTouches: 0,
		altKey: 0,
		metaKey: 0,
		ctrlKey: 0,
		shiftKey: 0,
		getModifierState: zd
	}));
	var Xd = rd(A({}, sd, {
		propertyName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	}));
	var Zd = rd(A({}, Ad, {
		deltaX: function(a) {
			return "deltaX" in a ? a.deltaX : "wheelDeltaX" in a ? -a.wheelDeltaX : 0;
		},
		deltaY: function(a) {
			return "deltaY" in a ? a.deltaY : "wheelDeltaY" in a ? -a.wheelDeltaY : "wheelDelta" in a ? -a.wheelDelta : 0;
		},
		deltaZ: 0,
		deltaMode: 0
	}));
	var $d = [
		9,
		13,
		27,
		32
	];
	var ae = ia && "CompositionEvent" in window;
	var be = null;
	ia && "documentMode" in document && (be = document.documentMode);
	var ce = ia && "TextEvent" in window && !be;
	var de = ia && (!ae || be && 8 < be && 11 >= be);
	var ee = String.fromCharCode(32);
	var fe = !1;
	function ge(a, b) {
		switch (a) {
			case "keyup": return -1 !== $d.indexOf(b.keyCode);
			case "keydown": return 229 !== b.keyCode;
			case "keypress":
			case "mousedown":
			case "focusout": return !0;
			default: return !1;
		}
	}
	function he(a) {
		a = a.detail;
		return "object" === typeof a && "data" in a ? a.data : null;
	}
	var ie = !1;
	function je(a, b) {
		switch (a) {
			case "compositionend": return he(b);
			case "keypress":
				if (32 !== b.which) return null;
				fe = !0;
				return ee;
			case "textInput": return a = b.data, a === ee && fe ? null : a;
			default: return null;
		}
	}
	function ke(a, b) {
		if (ie) return "compositionend" === a || !ae && ge(a, b) ? (a = nd(), md = ld = kd = null, ie = !1, a) : null;
		switch (a) {
			case "paste": return null;
			case "keypress":
				if (!(b.ctrlKey || b.altKey || b.metaKey) || b.ctrlKey && b.altKey) {
					if (b.char && 1 < b.char.length) return b.char;
					if (b.which) return String.fromCharCode(b.which);
				}
				return null;
			case "compositionend": return de && "ko" !== b.locale ? null : b.data;
			default: return null;
		}
	}
	var le = {
		color: !0,
		date: !0,
		datetime: !0,
		"datetime-local": !0,
		email: !0,
		month: !0,
		number: !0,
		password: !0,
		range: !0,
		search: !0,
		tel: !0,
		text: !0,
		time: !0,
		url: !0,
		week: !0
	};
	function me(a) {
		var b = a && a.nodeName && a.nodeName.toLowerCase();
		return "input" === b ? !!le[a.type] : "textarea" === b ? !0 : !1;
	}
	function ne(a, b, c, d) {
		Eb(d);
		b = oe(b, "onChange");
		0 < b.length && (c = new td("onChange", "change", null, c, d), a.push({
			event: c,
			listeners: b
		}));
	}
	var pe = null;
	var qe = null;
	function re(a) {
		se(a, 0);
	}
	function te(a) {
		if (Wa(ue(a))) return a;
	}
	function ve(a, b) {
		if ("change" === a) return b;
	}
	var we = !1;
	if (ia) {
		var xe;
		if (ia) {
			var ye = "oninput" in document;
			if (!ye) {
				var ze = document.createElement("div");
				ze.setAttribute("oninput", "return;");
				ye = "function" === typeof ze.oninput;
			}
			xe = ye;
		} else xe = !1;
		we = xe && (!document.documentMode || 9 < document.documentMode);
	}
	function Ae() {
		pe && (pe.detachEvent("onpropertychange", Be), qe = pe = null);
	}
	function Be(a) {
		if ("value" === a.propertyName && te(qe)) {
			var b = [];
			ne(b, qe, a, xb(a));
			Jb(re, b);
		}
	}
	function Ce(a, b, c) {
		"focusin" === a ? (Ae(), pe = b, qe = c, pe.attachEvent("onpropertychange", Be)) : "focusout" === a && Ae();
	}
	function De(a) {
		if ("selectionchange" === a || "keyup" === a || "keydown" === a) return te(qe);
	}
	function Ee(a, b) {
		if ("click" === a) return te(b);
	}
	function Fe(a, b) {
		if ("input" === a || "change" === a) return te(b);
	}
	function Ge(a, b) {
		return a === b && (0 !== a || 1 / a === 1 / b) || a !== a && b !== b;
	}
	var He = "function" === typeof Object.is ? Object.is : Ge;
	function Ie(a, b) {
		if (He(a, b)) return !0;
		if ("object" !== typeof a || null === a || "object" !== typeof b || null === b) return !1;
		var c = Object.keys(a), d = Object.keys(b);
		if (c.length !== d.length) return !1;
		for (d = 0; d < c.length; d++) {
			var e = c[d];
			if (!ja.call(b, e) || !He(a[e], b[e])) return !1;
		}
		return !0;
	}
	function Je(a) {
		for (; a && a.firstChild;) a = a.firstChild;
		return a;
	}
	function Ke(a, b) {
		var c = Je(a);
		a = 0;
		for (var d; c;) {
			if (3 === c.nodeType) {
				d = a + c.textContent.length;
				if (a <= b && d >= b) return {
					node: c,
					offset: b - a
				};
				a = d;
			}
			a: {
				for (; c;) {
					if (c.nextSibling) {
						c = c.nextSibling;
						break a;
					}
					c = c.parentNode;
				}
				c = void 0;
			}
			c = Je(c);
		}
	}
	function Le(a, b) {
		return a && b ? a === b ? !0 : a && 3 === a.nodeType ? !1 : b && 3 === b.nodeType ? Le(a, b.parentNode) : "contains" in a ? a.contains(b) : a.compareDocumentPosition ? !!(a.compareDocumentPosition(b) & 16) : !1 : !1;
	}
	function Me() {
		for (var a = window, b = Xa(); b instanceof a.HTMLIFrameElement;) {
			try {
				var c = "string" === typeof b.contentWindow.location.href;
			} catch (d) {
				c = !1;
			}
			if (c) a = b.contentWindow;
			else break;
			b = Xa(a.document);
		}
		return b;
	}
	function Ne(a) {
		var b = a && a.nodeName && a.nodeName.toLowerCase();
		return b && ("input" === b && ("text" === a.type || "search" === a.type || "tel" === a.type || "url" === a.type || "password" === a.type) || "textarea" === b || "true" === a.contentEditable);
	}
	function Oe(a) {
		var b = Me(), c = a.focusedElem, d = a.selectionRange;
		if (b !== c && c && c.ownerDocument && Le(c.ownerDocument.documentElement, c)) {
			if (null !== d && Ne(c)) {
				if (b = d.start, a = d.end, void 0 === a && (a = b), "selectionStart" in c) c.selectionStart = b, c.selectionEnd = Math.min(a, c.value.length);
				else if (a = (b = c.ownerDocument || document) && b.defaultView || window, a.getSelection) {
					a = a.getSelection();
					var e = c.textContent.length, f = Math.min(d.start, e);
					d = void 0 === d.end ? f : Math.min(d.end, e);
					!a.extend && f > d && (e = d, d = f, f = e);
					e = Ke(c, f);
					var g = Ke(c, d);
					e && g && (1 !== a.rangeCount || a.anchorNode !== e.node || a.anchorOffset !== e.offset || a.focusNode !== g.node || a.focusOffset !== g.offset) && (b = b.createRange(), b.setStart(e.node, e.offset), a.removeAllRanges(), f > d ? (a.addRange(b), a.extend(g.node, g.offset)) : (b.setEnd(g.node, g.offset), a.addRange(b)));
				}
			}
			b = [];
			for (a = c; a = a.parentNode;) 1 === a.nodeType && b.push({
				element: a,
				left: a.scrollLeft,
				top: a.scrollTop
			});
			"function" === typeof c.focus && c.focus();
			for (c = 0; c < b.length; c++) a = b[c], a.element.scrollLeft = a.left, a.element.scrollTop = a.top;
		}
	}
	var Pe = ia && "documentMode" in document && 11 >= document.documentMode;
	var Qe = null;
	var Re = null;
	var Se = null;
	var Te = !1;
	function Ue(a, b, c) {
		var d = c.window === c ? c.document : 9 === c.nodeType ? c : c.ownerDocument;
		Te || null == Qe || Qe !== Xa(d) || (d = Qe, "selectionStart" in d && Ne(d) ? d = {
			start: d.selectionStart,
			end: d.selectionEnd
		} : (d = (d.ownerDocument && d.ownerDocument.defaultView || window).getSelection(), d = {
			anchorNode: d.anchorNode,
			anchorOffset: d.anchorOffset,
			focusNode: d.focusNode,
			focusOffset: d.focusOffset
		}), Se && Ie(Se, d) || (Se = d, d = oe(Re, "onSelect"), 0 < d.length && (b = new td("onSelect", "select", null, b, c), a.push({
			event: b,
			listeners: d
		}), b.target = Qe)));
	}
	function Ve(a, b) {
		var c = {};
		c[a.toLowerCase()] = b.toLowerCase();
		c["Webkit" + a] = "webkit" + b;
		c["Moz" + a] = "moz" + b;
		return c;
	}
	var We = {
		animationend: Ve("Animation", "AnimationEnd"),
		animationiteration: Ve("Animation", "AnimationIteration"),
		animationstart: Ve("Animation", "AnimationStart"),
		transitionend: Ve("Transition", "TransitionEnd")
	};
	var Xe = {};
	var Ye = {};
	ia && (Ye = document.createElement("div").style, "AnimationEvent" in window || (delete We.animationend.animation, delete We.animationiteration.animation, delete We.animationstart.animation), "TransitionEvent" in window || delete We.transitionend.transition);
	function Ze(a) {
		if (Xe[a]) return Xe[a];
		if (!We[a]) return a;
		var b = We[a], c;
		for (c in b) if (b.hasOwnProperty(c) && c in Ye) return Xe[a] = b[c];
		return a;
	}
	var $e = Ze("animationend");
	var af = Ze("animationiteration");
	var bf = Ze("animationstart");
	var cf = Ze("transitionend");
	var df = /* @__PURE__ */ new Map();
	var ef = "abort auxClick cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");
	function ff(a, b) {
		df.set(a, b);
		fa(b, [a]);
	}
	for (var gf = 0; gf < ef.length; gf++) {
		var hf = ef[gf];
		ff(hf.toLowerCase(), "on" + (hf[0].toUpperCase() + hf.slice(1)));
	}
	ff($e, "onAnimationEnd");
	ff(af, "onAnimationIteration");
	ff(bf, "onAnimationStart");
	ff("dblclick", "onDoubleClick");
	ff("focusin", "onFocus");
	ff("focusout", "onBlur");
	ff(cf, "onTransitionEnd");
	ha("onMouseEnter", ["mouseout", "mouseover"]);
	ha("onMouseLeave", ["mouseout", "mouseover"]);
	ha("onPointerEnter", ["pointerout", "pointerover"]);
	ha("onPointerLeave", ["pointerout", "pointerover"]);
	fa("onChange", "change click focusin focusout input keydown keyup selectionchange".split(" "));
	fa("onSelect", "focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" "));
	fa("onBeforeInput", [
		"compositionend",
		"keypress",
		"textInput",
		"paste"
	]);
	fa("onCompositionEnd", "compositionend focusout keydown keypress keyup mousedown".split(" "));
	fa("onCompositionStart", "compositionstart focusout keydown keypress keyup mousedown".split(" "));
	fa("onCompositionUpdate", "compositionupdate focusout keydown keypress keyup mousedown".split(" "));
	var lf = "abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" ");
	var mf = new Set("cancel close invalid load scroll toggle".split(" ").concat(lf));
	function nf(a, b, c) {
		var d = a.type || "unknown-event";
		a.currentTarget = c;
		Ub(d, b, void 0, a);
		a.currentTarget = null;
	}
	function se(a, b) {
		b = 0 !== (b & 4);
		for (var c = 0; c < a.length; c++) {
			var d = a[c], e = d.event;
			d = d.listeners;
			a: {
				var f = void 0;
				if (b) for (var g = d.length - 1; 0 <= g; g--) {
					var h = d[g], k = h.instance, l = h.currentTarget;
					h = h.listener;
					if (k !== f && e.isPropagationStopped()) break a;
					nf(e, h, l);
					f = k;
				}
				else for (g = 0; g < d.length; g++) {
					h = d[g];
					k = h.instance;
					l = h.currentTarget;
					h = h.listener;
					if (k !== f && e.isPropagationStopped()) break a;
					nf(e, h, l);
					f = k;
				}
			}
		}
		if (Qb) throw a = Rb, Qb = !1, Rb = null, a;
	}
	function D(a, b) {
		var c = b[of];
		void 0 === c && (c = b[of] = /* @__PURE__ */ new Set());
		var d = a + "__bubble";
		c.has(d) || (pf(b, a, 2, !1), c.add(d));
	}
	function qf(a, b, c) {
		var d = 0;
		b && (d |= 4);
		pf(c, a, d, b);
	}
	var rf = "_reactListening" + Math.random().toString(36).slice(2);
	function sf(a) {
		if (!a[rf]) {
			a[rf] = !0;
			da.forEach(function(b) {
				"selectionchange" !== b && (mf.has(b) || qf(b, !1, a), qf(b, !0, a));
			});
			var b = 9 === a.nodeType ? a : a.ownerDocument;
			null === b || b[rf] || (b[rf] = !0, qf("selectionchange", !1, b));
		}
	}
	function pf(a, b, c, d) {
		switch (jd(b)) {
			case 1:
				var e = ed;
				break;
			case 4:
				e = gd;
				break;
			default: e = fd;
		}
		c = e.bind(null, b, c, a);
		e = void 0;
		!Lb || "touchstart" !== b && "touchmove" !== b && "wheel" !== b || (e = !0);
		d ? void 0 !== e ? a.addEventListener(b, c, {
			capture: !0,
			passive: e
		}) : a.addEventListener(b, c, !0) : void 0 !== e ? a.addEventListener(b, c, { passive: e }) : a.addEventListener(b, c, !1);
	}
	function hd(a, b, c, d, e) {
		var f = d;
		if (0 === (b & 1) && 0 === (b & 2) && null !== d) a: for (;;) {
			if (null === d) return;
			var g = d.tag;
			if (3 === g || 4 === g) {
				var h = d.stateNode.containerInfo;
				if (h === e || 8 === h.nodeType && h.parentNode === e) break;
				if (4 === g) for (g = d.return; null !== g;) {
					var k = g.tag;
					if (3 === k || 4 === k) {
						if (k = g.stateNode.containerInfo, k === e || 8 === k.nodeType && k.parentNode === e) return;
					}
					g = g.return;
				}
				for (; null !== h;) {
					g = Wc(h);
					if (null === g) return;
					k = g.tag;
					if (5 === k || 6 === k) {
						d = f = g;
						continue a;
					}
					h = h.parentNode;
				}
			}
			d = d.return;
		}
		Jb(function() {
			var d = f, e = xb(c), g = [];
			a: {
				var h = df.get(a);
				if (void 0 !== h) {
					var k = td, n = a;
					switch (a) {
						case "keypress": if (0 === od(c)) break a;
						case "keydown":
						case "keyup":
							k = Rd;
							break;
						case "focusin":
							n = "focus";
							k = Fd;
							break;
						case "focusout":
							n = "blur";
							k = Fd;
							break;
						case "beforeblur":
						case "afterblur":
							k = Fd;
							break;
						case "click": if (2 === c.button) break a;
						case "auxclick":
						case "dblclick":
						case "mousedown":
						case "mousemove":
						case "mouseup":
						case "mouseout":
						case "mouseover":
						case "contextmenu":
							k = Bd;
							break;
						case "drag":
						case "dragend":
						case "dragenter":
						case "dragexit":
						case "dragleave":
						case "dragover":
						case "dragstart":
						case "drop":
							k = Dd;
							break;
						case "touchcancel":
						case "touchend":
						case "touchmove":
						case "touchstart":
							k = Vd;
							break;
						case $e:
						case af:
						case bf:
							k = Hd;
							break;
						case cf:
							k = Xd;
							break;
						case "scroll":
							k = vd;
							break;
						case "wheel":
							k = Zd;
							break;
						case "copy":
						case "cut":
						case "paste":
							k = Jd;
							break;
						case "gotpointercapture":
						case "lostpointercapture":
						case "pointercancel":
						case "pointerdown":
						case "pointermove":
						case "pointerout":
						case "pointerover":
						case "pointerup": k = Td;
					}
					var t = 0 !== (b & 4), J = !t && "scroll" === a, x = t ? null !== h ? h + "Capture" : null : h;
					t = [];
					for (var w = d, u; null !== w;) {
						u = w;
						var F = u.stateNode;
						5 === u.tag && null !== F && (u = F, null !== x && (F = Kb(w, x), null != F && t.push(tf(w, F, u))));
						if (J) break;
						w = w.return;
					}
					0 < t.length && (h = new k(h, n, null, c, e), g.push({
						event: h,
						listeners: t
					}));
				}
			}
			if (0 === (b & 7)) {
				a: {
					h = "mouseover" === a || "pointerover" === a;
					k = "mouseout" === a || "pointerout" === a;
					if (h && c !== wb && (n = c.relatedTarget || c.fromElement) && (Wc(n) || n[uf])) break a;
					if (k || h) {
						h = e.window === e ? e : (h = e.ownerDocument) ? h.defaultView || h.parentWindow : window;
						if (k) {
							if (n = c.relatedTarget || c.toElement, k = d, n = n ? Wc(n) : null, null !== n && (J = Vb(n), n !== J || 5 !== n.tag && 6 !== n.tag)) n = null;
						} else k = null, n = d;
						if (k !== n) {
							t = Bd;
							F = "onMouseLeave";
							x = "onMouseEnter";
							w = "mouse";
							if ("pointerout" === a || "pointerover" === a) t = Td, F = "onPointerLeave", x = "onPointerEnter", w = "pointer";
							J = null == k ? h : ue(k);
							u = null == n ? h : ue(n);
							h = new t(F, w + "leave", k, c, e);
							h.target = J;
							h.relatedTarget = u;
							F = null;
							Wc(e) === d && (t = new t(x, w + "enter", n, c, e), t.target = u, t.relatedTarget = J, F = t);
							J = F;
							if (k && n) b: {
								t = k;
								x = n;
								w = 0;
								for (u = t; u; u = vf(u)) w++;
								u = 0;
								for (F = x; F; F = vf(F)) u++;
								for (; 0 < w - u;) t = vf(t), w--;
								for (; 0 < u - w;) x = vf(x), u--;
								for (; w--;) {
									if (t === x || null !== x && t === x.alternate) break b;
									t = vf(t);
									x = vf(x);
								}
								t = null;
							}
							else t = null;
							null !== k && wf(g, h, k, t, !1);
							null !== n && null !== J && wf(g, J, n, t, !0);
						}
					}
				}
				a: {
					h = d ? ue(d) : window;
					k = h.nodeName && h.nodeName.toLowerCase();
					if ("select" === k || "input" === k && "file" === h.type) var na = ve;
					else if (me(h)) if (we) na = Fe;
					else {
						na = De;
						var xa = Ce;
					}
					else (k = h.nodeName) && "input" === k.toLowerCase() && ("checkbox" === h.type || "radio" === h.type) && (na = Ee);
					if (na && (na = na(a, d))) {
						ne(g, na, c, e);
						break a;
					}
					xa && xa(a, h, d);
					"focusout" === a && (xa = h._wrapperState) && xa.controlled && "number" === h.type && cb(h, "number", h.value);
				}
				xa = d ? ue(d) : window;
				switch (a) {
					case "focusin":
						if (me(xa) || "true" === xa.contentEditable) Qe = xa, Re = d, Se = null;
						break;
					case "focusout":
						Se = Re = Qe = null;
						break;
					case "mousedown":
						Te = !0;
						break;
					case "contextmenu":
					case "mouseup":
					case "dragend":
						Te = !1;
						Ue(g, c, e);
						break;
					case "selectionchange": if (Pe) break;
					case "keydown":
					case "keyup": Ue(g, c, e);
				}
				var $a;
				if (ae) b: {
					switch (a) {
						case "compositionstart":
							var ba = "onCompositionStart";
							break b;
						case "compositionend":
							ba = "onCompositionEnd";
							break b;
						case "compositionupdate":
							ba = "onCompositionUpdate";
							break b;
					}
					ba = void 0;
				}
				else ie ? ge(a, c) && (ba = "onCompositionEnd") : "keydown" === a && 229 === c.keyCode && (ba = "onCompositionStart");
				ba && (de && "ko" !== c.locale && (ie || "onCompositionStart" !== ba ? "onCompositionEnd" === ba && ie && ($a = nd()) : (kd = e, ld = "value" in kd ? kd.value : kd.textContent, ie = !0)), xa = oe(d, ba), 0 < xa.length && (ba = new Ld(ba, a, null, c, e), g.push({
					event: ba,
					listeners: xa
				}), $a ? ba.data = $a : ($a = he(c), null !== $a && (ba.data = $a))));
				if ($a = ce ? je(a, c) : ke(a, c)) d = oe(d, "onBeforeInput"), 0 < d.length && (e = new Ld("onBeforeInput", "beforeinput", null, c, e), g.push({
					event: e,
					listeners: d
				}), e.data = $a);
			}
			se(g, b);
		});
	}
	function tf(a, b, c) {
		return {
			instance: a,
			listener: b,
			currentTarget: c
		};
	}
	function oe(a, b) {
		for (var c = b + "Capture", d = []; null !== a;) {
			var e = a, f = e.stateNode;
			5 === e.tag && null !== f && (e = f, f = Kb(a, c), null != f && d.unshift(tf(a, f, e)), f = Kb(a, b), null != f && d.push(tf(a, f, e)));
			a = a.return;
		}
		return d;
	}
	function vf(a) {
		if (null === a) return null;
		do
			a = a.return;
		while (a && 5 !== a.tag);
		return a ? a : null;
	}
	function wf(a, b, c, d, e) {
		for (var f = b._reactName, g = []; null !== c && c !== d;) {
			var h = c, k = h.alternate, l = h.stateNode;
			if (null !== k && k === d) break;
			5 === h.tag && null !== l && (h = l, e ? (k = Kb(c, f), null != k && g.unshift(tf(c, k, h))) : e || (k = Kb(c, f), null != k && g.push(tf(c, k, h))));
			c = c.return;
		}
		0 !== g.length && a.push({
			event: b,
			listeners: g
		});
	}
	var xf = /\r\n?/g;
	var yf = /\u0000|\uFFFD/g;
	function zf(a) {
		return ("string" === typeof a ? a : "" + a).replace(xf, "\n").replace(yf, "");
	}
	function Af(a, b, c) {
		b = zf(b);
		if (zf(a) !== b && c) throw Error(p(425));
	}
	function Bf() {}
	var Cf = null;
	var Df = null;
	function Ef(a, b) {
		return "textarea" === a || "noscript" === a || "string" === typeof b.children || "number" === typeof b.children || "object" === typeof b.dangerouslySetInnerHTML && null !== b.dangerouslySetInnerHTML && null != b.dangerouslySetInnerHTML.__html;
	}
	var Ff = "function" === typeof setTimeout ? setTimeout : void 0;
	var Gf = "function" === typeof clearTimeout ? clearTimeout : void 0;
	var Hf = "function" === typeof Promise ? Promise : void 0;
	var Jf = "function" === typeof queueMicrotask ? queueMicrotask : "undefined" !== typeof Hf ? function(a) {
		return Hf.resolve(null).then(a).catch(If);
	} : Ff;
	function If(a) {
		setTimeout(function() {
			throw a;
		});
	}
	function Kf(a, b) {
		var c = b, d = 0;
		do {
			var e = c.nextSibling;
			a.removeChild(c);
			if (e && 8 === e.nodeType) if (c = e.data, "/$" === c) {
				if (0 === d) {
					a.removeChild(e);
					bd(b);
					return;
				}
				d--;
			} else "$" !== c && "$?" !== c && "$!" !== c || d++;
			c = e;
		} while (c);
		bd(b);
	}
	function Lf(a) {
		for (; null != a; a = a.nextSibling) {
			var b = a.nodeType;
			if (1 === b || 3 === b) break;
			if (8 === b) {
				b = a.data;
				if ("$" === b || "$!" === b || "$?" === b) break;
				if ("/$" === b) return null;
			}
		}
		return a;
	}
	function Mf(a) {
		a = a.previousSibling;
		for (var b = 0; a;) {
			if (8 === a.nodeType) {
				var c = a.data;
				if ("$" === c || "$!" === c || "$?" === c) {
					if (0 === b) return a;
					b--;
				} else "/$" === c && b++;
			}
			a = a.previousSibling;
		}
		return null;
	}
	var Nf = Math.random().toString(36).slice(2);
	var Of = "__reactFiber$" + Nf;
	var Pf = "__reactProps$" + Nf;
	var uf = "__reactContainer$" + Nf;
	var of = "__reactEvents$" + Nf;
	var Qf = "__reactListeners$" + Nf;
	var Rf = "__reactHandles$" + Nf;
	function Wc(a) {
		var b = a[Of];
		if (b) return b;
		for (var c = a.parentNode; c;) {
			if (b = c[uf] || c[Of]) {
				c = b.alternate;
				if (null !== b.child || null !== c && null !== c.child) for (a = Mf(a); null !== a;) {
					if (c = a[Of]) return c;
					a = Mf(a);
				}
				return b;
			}
			a = c;
			c = a.parentNode;
		}
		return null;
	}
	function Cb(a) {
		a = a[Of] || a[uf];
		return !a || 5 !== a.tag && 6 !== a.tag && 13 !== a.tag && 3 !== a.tag ? null : a;
	}
	function ue(a) {
		if (5 === a.tag || 6 === a.tag) return a.stateNode;
		throw Error(p(33));
	}
	function Db(a) {
		return a[Pf] || null;
	}
	var Sf = [];
	var Tf = -1;
	function Uf(a) {
		return { current: a };
	}
	function E(a) {
		0 > Tf || (a.current = Sf[Tf], Sf[Tf] = null, Tf--);
	}
	function G(a, b) {
		Tf++;
		Sf[Tf] = a.current;
		a.current = b;
	}
	var Vf = {};
	var H = Uf(Vf);
	var Wf = Uf(!1);
	var Xf = Vf;
	function Yf(a, b) {
		var c = a.type.contextTypes;
		if (!c) return Vf;
		var d = a.stateNode;
		if (d && d.__reactInternalMemoizedUnmaskedChildContext === b) return d.__reactInternalMemoizedMaskedChildContext;
		var e = {}, f;
		for (f in c) e[f] = b[f];
		d && (a = a.stateNode, a.__reactInternalMemoizedUnmaskedChildContext = b, a.__reactInternalMemoizedMaskedChildContext = e);
		return e;
	}
	function Zf(a) {
		a = a.childContextTypes;
		return null !== a && void 0 !== a;
	}
	function $f() {
		E(Wf);
		E(H);
	}
	function ag(a, b, c) {
		if (H.current !== Vf) throw Error(p(168));
		G(H, b);
		G(Wf, c);
	}
	function bg(a, b, c) {
		var d = a.stateNode;
		b = b.childContextTypes;
		if ("function" !== typeof d.getChildContext) return c;
		d = d.getChildContext();
		for (var e in d) if (!(e in b)) throw Error(p(108, Ra(a) || "Unknown", e));
		return A({}, c, d);
	}
	function cg(a) {
		a = (a = a.stateNode) && a.__reactInternalMemoizedMergedChildContext || Vf;
		Xf = H.current;
		G(H, a);
		G(Wf, Wf.current);
		return !0;
	}
	function dg(a, b, c) {
		var d = a.stateNode;
		if (!d) throw Error(p(169));
		c ? (a = bg(a, b, Xf), d.__reactInternalMemoizedMergedChildContext = a, E(Wf), E(H), G(H, a)) : E(Wf);
		G(Wf, c);
	}
	var eg = null;
	var fg = !1;
	var gg = !1;
	function hg(a) {
		null === eg ? eg = [a] : eg.push(a);
	}
	function ig(a) {
		fg = !0;
		hg(a);
	}
	function jg() {
		if (!gg && null !== eg) {
			gg = !0;
			var a = 0, b = C;
			try {
				var c = eg;
				for (C = 1; a < c.length; a++) {
					var d = c[a];
					do
						d = d(!0);
					while (null !== d);
				}
				eg = null;
				fg = !1;
			} catch (e) {
				throw null !== eg && (eg = eg.slice(a + 1)), ac(fc, jg), e;
			} finally {
				C = b, gg = !1;
			}
		}
		return null;
	}
	var kg = [];
	var lg = 0;
	var mg = null;
	var ng = 0;
	var og = [];
	var pg = 0;
	var qg = null;
	var rg = 1;
	var sg = "";
	function tg(a, b) {
		kg[lg++] = ng;
		kg[lg++] = mg;
		mg = a;
		ng = b;
	}
	function ug(a, b, c) {
		og[pg++] = rg;
		og[pg++] = sg;
		og[pg++] = qg;
		qg = a;
		var d = rg;
		a = sg;
		var e = 32 - oc(d) - 1;
		d &= ~(1 << e);
		c += 1;
		var f = 32 - oc(b) + e;
		if (30 < f) {
			var g = e - e % 5;
			f = (d & (1 << g) - 1).toString(32);
			d >>= g;
			e -= g;
			rg = 1 << 32 - oc(b) + e | c << e | d;
			sg = f + a;
		} else rg = 1 << f | c << e | d, sg = a;
	}
	function vg(a) {
		null !== a.return && (tg(a, 1), ug(a, 1, 0));
	}
	function wg(a) {
		for (; a === mg;) mg = kg[--lg], kg[lg] = null, ng = kg[--lg], kg[lg] = null;
		for (; a === qg;) qg = og[--pg], og[pg] = null, sg = og[--pg], og[pg] = null, rg = og[--pg], og[pg] = null;
	}
	var xg = null;
	var yg = null;
	var I = !1;
	var zg = null;
	function Ag(a, b) {
		var c = Bg(5, null, null, 0);
		c.elementType = "DELETED";
		c.stateNode = b;
		c.return = a;
		b = a.deletions;
		null === b ? (a.deletions = [c], a.flags |= 16) : b.push(c);
	}
	function Cg(a, b) {
		switch (a.tag) {
			case 5:
				var c = a.type;
				b = 1 !== b.nodeType || c.toLowerCase() !== b.nodeName.toLowerCase() ? null : b;
				return null !== b ? (a.stateNode = b, xg = a, yg = Lf(b.firstChild), !0) : !1;
			case 6: return b = "" === a.pendingProps || 3 !== b.nodeType ? null : b, null !== b ? (a.stateNode = b, xg = a, yg = null, !0) : !1;
			case 13: return b = 8 !== b.nodeType ? null : b, null !== b ? (c = null !== qg ? {
				id: rg,
				overflow: sg
			} : null, a.memoizedState = {
				dehydrated: b,
				treeContext: c,
				retryLane: 1073741824
			}, c = Bg(18, null, null, 0), c.stateNode = b, c.return = a, a.child = c, xg = a, yg = null, !0) : !1;
			default: return !1;
		}
	}
	function Dg(a) {
		return 0 !== (a.mode & 1) && 0 === (a.flags & 128);
	}
	function Eg(a) {
		if (I) {
			var b = yg;
			if (b) {
				var c = b;
				if (!Cg(a, b)) {
					if (Dg(a)) throw Error(p(418));
					b = Lf(c.nextSibling);
					var d = xg;
					b && Cg(a, b) ? Ag(d, c) : (a.flags = a.flags & -4097 | 2, I = !1, xg = a);
				}
			} else {
				if (Dg(a)) throw Error(p(418));
				a.flags = a.flags & -4097 | 2;
				I = !1;
				xg = a;
			}
		}
	}
	function Fg(a) {
		for (a = a.return; null !== a && 5 !== a.tag && 3 !== a.tag && 13 !== a.tag;) a = a.return;
		xg = a;
	}
	function Gg(a) {
		if (a !== xg) return !1;
		if (!I) return Fg(a), I = !0, !1;
		var b;
		(b = 3 !== a.tag) && !(b = 5 !== a.tag) && (b = a.type, b = "head" !== b && "body" !== b && !Ef(a.type, a.memoizedProps));
		if (b && (b = yg)) {
			if (Dg(a)) throw Hg(), Error(p(418));
			for (; b;) Ag(a, b), b = Lf(b.nextSibling);
		}
		Fg(a);
		if (13 === a.tag) {
			a = a.memoizedState;
			a = null !== a ? a.dehydrated : null;
			if (!a) throw Error(p(317));
			a: {
				a = a.nextSibling;
				for (b = 0; a;) {
					if (8 === a.nodeType) {
						var c = a.data;
						if ("/$" === c) {
							if (0 === b) {
								yg = Lf(a.nextSibling);
								break a;
							}
							b--;
						} else "$" !== c && "$!" !== c && "$?" !== c || b++;
					}
					a = a.nextSibling;
				}
				yg = null;
			}
		} else yg = xg ? Lf(a.stateNode.nextSibling) : null;
		return !0;
	}
	function Hg() {
		for (var a = yg; a;) a = Lf(a.nextSibling);
	}
	function Ig() {
		yg = xg = null;
		I = !1;
	}
	function Jg(a) {
		null === zg ? zg = [a] : zg.push(a);
	}
	var Kg = ua.ReactCurrentBatchConfig;
	function Lg(a, b, c) {
		a = c.ref;
		if (null !== a && "function" !== typeof a && "object" !== typeof a) {
			if (c._owner) {
				c = c._owner;
				if (c) {
					if (1 !== c.tag) throw Error(p(309));
					var d = c.stateNode;
				}
				if (!d) throw Error(p(147, a));
				var e = d, f = "" + a;
				if (null !== b && null !== b.ref && "function" === typeof b.ref && b.ref._stringRef === f) return b.ref;
				b = function(a) {
					var b = e.refs;
					null === a ? delete b[f] : b[f] = a;
				};
				b._stringRef = f;
				return b;
			}
			if ("string" !== typeof a) throw Error(p(284));
			if (!c._owner) throw Error(p(290, a));
		}
		return a;
	}
	function Mg(a, b) {
		a = Object.prototype.toString.call(b);
		throw Error(p(31, "[object Object]" === a ? "object with keys {" + Object.keys(b).join(", ") + "}" : a));
	}
	function Ng(a) {
		var b = a._init;
		return b(a._payload);
	}
	function Og(a) {
		function b(b, c) {
			if (a) {
				var d = b.deletions;
				null === d ? (b.deletions = [c], b.flags |= 16) : d.push(c);
			}
		}
		function c(c, d) {
			if (!a) return null;
			for (; null !== d;) b(c, d), d = d.sibling;
			return null;
		}
		function d(a, b) {
			for (a = /* @__PURE__ */ new Map(); null !== b;) null !== b.key ? a.set(b.key, b) : a.set(b.index, b), b = b.sibling;
			return a;
		}
		function e(a, b) {
			a = Pg(a, b);
			a.index = 0;
			a.sibling = null;
			return a;
		}
		function f(b, c, d) {
			b.index = d;
			if (!a) return b.flags |= 1048576, c;
			d = b.alternate;
			if (null !== d) return d = d.index, d < c ? (b.flags |= 2, c) : d;
			b.flags |= 2;
			return c;
		}
		function g(b) {
			a && null === b.alternate && (b.flags |= 2);
			return b;
		}
		function h(a, b, c, d) {
			if (null === b || 6 !== b.tag) return b = Qg(c, a.mode, d), b.return = a, b;
			b = e(b, c);
			b.return = a;
			return b;
		}
		function k(a, b, c, d) {
			var f = c.type;
			if (f === ya) return m(a, b, c.props.children, d, c.key);
			if (null !== b && (b.elementType === f || "object" === typeof f && null !== f && f.$$typeof === Ha && Ng(f) === b.type)) return d = e(b, c.props), d.ref = Lg(a, b, c), d.return = a, d;
			d = Rg(c.type, c.key, c.props, null, a.mode, d);
			d.ref = Lg(a, b, c);
			d.return = a;
			return d;
		}
		function l(a, b, c, d) {
			if (null === b || 4 !== b.tag || b.stateNode.containerInfo !== c.containerInfo || b.stateNode.implementation !== c.implementation) return b = Sg(c, a.mode, d), b.return = a, b;
			b = e(b, c.children || []);
			b.return = a;
			return b;
		}
		function m(a, b, c, d, f) {
			if (null === b || 7 !== b.tag) return b = Tg(c, a.mode, d, f), b.return = a, b;
			b = e(b, c);
			b.return = a;
			return b;
		}
		function q(a, b, c) {
			if ("string" === typeof b && "" !== b || "number" === typeof b) return b = Qg("" + b, a.mode, c), b.return = a, b;
			if ("object" === typeof b && null !== b) {
				switch (b.$$typeof) {
					case va: return c = Rg(b.type, b.key, b.props, null, a.mode, c), c.ref = Lg(a, null, b), c.return = a, c;
					case wa: return b = Sg(b, a.mode, c), b.return = a, b;
					case Ha:
						var d = b._init;
						return q(a, d(b._payload), c);
				}
				if (eb(b) || Ka(b)) return b = Tg(b, a.mode, c, null), b.return = a, b;
				Mg(a, b);
			}
			return null;
		}
		function r(a, b, c, d) {
			var e = null !== b ? b.key : null;
			if ("string" === typeof c && "" !== c || "number" === typeof c) return null !== e ? null : h(a, b, "" + c, d);
			if ("object" === typeof c && null !== c) {
				switch (c.$$typeof) {
					case va: return c.key === e ? k(a, b, c, d) : null;
					case wa: return c.key === e ? l(a, b, c, d) : null;
					case Ha: return e = c._init, r(a, b, e(c._payload), d);
				}
				if (eb(c) || Ka(c)) return null !== e ? null : m(a, b, c, d, null);
				Mg(a, c);
			}
			return null;
		}
		function y(a, b, c, d, e) {
			if ("string" === typeof d && "" !== d || "number" === typeof d) return a = a.get(c) || null, h(b, a, "" + d, e);
			if ("object" === typeof d && null !== d) {
				switch (d.$$typeof) {
					case va: return a = a.get(null === d.key ? c : d.key) || null, k(b, a, d, e);
					case wa: return a = a.get(null === d.key ? c : d.key) || null, l(b, a, d, e);
					case Ha:
						var f = d._init;
						return y(a, b, c, f(d._payload), e);
				}
				if (eb(d) || Ka(d)) return a = a.get(c) || null, m(b, a, d, e, null);
				Mg(b, d);
			}
			return null;
		}
		function n(e, g, h, k) {
			for (var l = null, m = null, u = g, w = g = 0, x = null; null !== u && w < h.length; w++) {
				u.index > w ? (x = u, u = null) : x = u.sibling;
				var n = r(e, u, h[w], k);
				if (null === n) {
					null === u && (u = x);
					break;
				}
				a && u && null === n.alternate && b(e, u);
				g = f(n, g, w);
				null === m ? l = n : m.sibling = n;
				m = n;
				u = x;
			}
			if (w === h.length) return c(e, u), I && tg(e, w), l;
			if (null === u) {
				for (; w < h.length; w++) u = q(e, h[w], k), null !== u && (g = f(u, g, w), null === m ? l = u : m.sibling = u, m = u);
				I && tg(e, w);
				return l;
			}
			for (u = d(e, u); w < h.length; w++) x = y(u, e, w, h[w], k), null !== x && (a && null !== x.alternate && u.delete(null === x.key ? w : x.key), g = f(x, g, w), null === m ? l = x : m.sibling = x, m = x);
			a && u.forEach(function(a) {
				return b(e, a);
			});
			I && tg(e, w);
			return l;
		}
		function t(e, g, h, k) {
			var l = Ka(h);
			if ("function" !== typeof l) throw Error(p(150));
			h = l.call(h);
			if (null == h) throw Error(p(151));
			for (var u = l = null, m = g, w = g = 0, x = null, n = h.next(); null !== m && !n.done; w++, n = h.next()) {
				m.index > w ? (x = m, m = null) : x = m.sibling;
				var t = r(e, m, n.value, k);
				if (null === t) {
					null === m && (m = x);
					break;
				}
				a && m && null === t.alternate && b(e, m);
				g = f(t, g, w);
				null === u ? l = t : u.sibling = t;
				u = t;
				m = x;
			}
			if (n.done) return c(e, m), I && tg(e, w), l;
			if (null === m) {
				for (; !n.done; w++, n = h.next()) n = q(e, n.value, k), null !== n && (g = f(n, g, w), null === u ? l = n : u.sibling = n, u = n);
				I && tg(e, w);
				return l;
			}
			for (m = d(e, m); !n.done; w++, n = h.next()) n = y(m, e, w, n.value, k), null !== n && (a && null !== n.alternate && m.delete(null === n.key ? w : n.key), g = f(n, g, w), null === u ? l = n : u.sibling = n, u = n);
			a && m.forEach(function(a) {
				return b(e, a);
			});
			I && tg(e, w);
			return l;
		}
		function J(a, d, f, h) {
			"object" === typeof f && null !== f && f.type === ya && null === f.key && (f = f.props.children);
			if ("object" === typeof f && null !== f) {
				switch (f.$$typeof) {
					case va:
						a: {
							for (var k = f.key, l = d; null !== l;) {
								if (l.key === k) {
									k = f.type;
									if (k === ya) {
										if (7 === l.tag) {
											c(a, l.sibling);
											d = e(l, f.props.children);
											d.return = a;
											a = d;
											break a;
										}
									} else if (l.elementType === k || "object" === typeof k && null !== k && k.$$typeof === Ha && Ng(k) === l.type) {
										c(a, l.sibling);
										d = e(l, f.props);
										d.ref = Lg(a, l, f);
										d.return = a;
										a = d;
										break a;
									}
									c(a, l);
									break;
								} else b(a, l);
								l = l.sibling;
							}
							f.type === ya ? (d = Tg(f.props.children, a.mode, h, f.key), d.return = a, a = d) : (h = Rg(f.type, f.key, f.props, null, a.mode, h), h.ref = Lg(a, d, f), h.return = a, a = h);
						}
						return g(a);
					case wa:
						a: {
							for (l = f.key; null !== d;) {
								if (d.key === l) if (4 === d.tag && d.stateNode.containerInfo === f.containerInfo && d.stateNode.implementation === f.implementation) {
									c(a, d.sibling);
									d = e(d, f.children || []);
									d.return = a;
									a = d;
									break a;
								} else {
									c(a, d);
									break;
								}
								else b(a, d);
								d = d.sibling;
							}
							d = Sg(f, a.mode, h);
							d.return = a;
							a = d;
						}
						return g(a);
					case Ha: return l = f._init, J(a, d, l(f._payload), h);
				}
				if (eb(f)) return n(a, d, f, h);
				if (Ka(f)) return t(a, d, f, h);
				Mg(a, f);
			}
			return "string" === typeof f && "" !== f || "number" === typeof f ? (f = "" + f, null !== d && 6 === d.tag ? (c(a, d.sibling), d = e(d, f), d.return = a, a = d) : (c(a, d), d = Qg(f, a.mode, h), d.return = a, a = d), g(a)) : c(a, d);
		}
		return J;
	}
	var Ug = Og(!0);
	var Vg = Og(!1);
	var Wg = Uf(null);
	var Xg = null;
	var Yg = null;
	var Zg = null;
	function $g() {
		Zg = Yg = Xg = null;
	}
	function ah(a) {
		var b = Wg.current;
		E(Wg);
		a._currentValue = b;
	}
	function bh(a, b, c) {
		for (; null !== a;) {
			var d = a.alternate;
			(a.childLanes & b) !== b ? (a.childLanes |= b, null !== d && (d.childLanes |= b)) : null !== d && (d.childLanes & b) !== b && (d.childLanes |= b);
			if (a === c) break;
			a = a.return;
		}
	}
	function ch(a, b) {
		Xg = a;
		Zg = Yg = null;
		a = a.dependencies;
		null !== a && null !== a.firstContext && (0 !== (a.lanes & b) && (dh = !0), a.firstContext = null);
	}
	function eh(a) {
		var b = a._currentValue;
		if (Zg !== a) if (a = {
			context: a,
			memoizedValue: b,
			next: null
		}, null === Yg) {
			if (null === Xg) throw Error(p(308));
			Yg = a;
			Xg.dependencies = {
				lanes: 0,
				firstContext: a
			};
		} else Yg = Yg.next = a;
		return b;
	}
	var fh = null;
	function gh(a) {
		null === fh ? fh = [a] : fh.push(a);
	}
	function hh(a, b, c, d) {
		var e = b.interleaved;
		null === e ? (c.next = c, gh(b)) : (c.next = e.next, e.next = c);
		b.interleaved = c;
		return ih(a, d);
	}
	function ih(a, b) {
		a.lanes |= b;
		var c = a.alternate;
		null !== c && (c.lanes |= b);
		c = a;
		for (a = a.return; null !== a;) a.childLanes |= b, c = a.alternate, null !== c && (c.childLanes |= b), c = a, a = a.return;
		return 3 === c.tag ? c.stateNode : null;
	}
	var jh = !1;
	function kh(a) {
		a.updateQueue = {
			baseState: a.memoizedState,
			firstBaseUpdate: null,
			lastBaseUpdate: null,
			shared: {
				pending: null,
				interleaved: null,
				lanes: 0
			},
			effects: null
		};
	}
	function lh(a, b) {
		a = a.updateQueue;
		b.updateQueue === a && (b.updateQueue = {
			baseState: a.baseState,
			firstBaseUpdate: a.firstBaseUpdate,
			lastBaseUpdate: a.lastBaseUpdate,
			shared: a.shared,
			effects: a.effects
		});
	}
	function mh(a, b) {
		return {
			eventTime: a,
			lane: b,
			tag: 0,
			payload: null,
			callback: null,
			next: null
		};
	}
	function nh(a, b, c) {
		var d = a.updateQueue;
		if (null === d) return null;
		d = d.shared;
		if (0 !== (K & 2)) {
			var e = d.pending;
			null === e ? b.next = b : (b.next = e.next, e.next = b);
			d.pending = b;
			return ih(a, c);
		}
		e = d.interleaved;
		null === e ? (b.next = b, gh(d)) : (b.next = e.next, e.next = b);
		d.interleaved = b;
		return ih(a, c);
	}
	function oh(a, b, c) {
		b = b.updateQueue;
		if (null !== b && (b = b.shared, 0 !== (c & 4194240))) {
			var d = b.lanes;
			d &= a.pendingLanes;
			c |= d;
			b.lanes = c;
			Cc(a, c);
		}
	}
	function ph(a, b) {
		var c = a.updateQueue, d = a.alternate;
		if (null !== d && (d = d.updateQueue, c === d)) {
			var e = null, f = null;
			c = c.firstBaseUpdate;
			if (null !== c) {
				do {
					var g = {
						eventTime: c.eventTime,
						lane: c.lane,
						tag: c.tag,
						payload: c.payload,
						callback: c.callback,
						next: null
					};
					null === f ? e = f = g : f = f.next = g;
					c = c.next;
				} while (null !== c);
				null === f ? e = f = b : f = f.next = b;
			} else e = f = b;
			c = {
				baseState: d.baseState,
				firstBaseUpdate: e,
				lastBaseUpdate: f,
				shared: d.shared,
				effects: d.effects
			};
			a.updateQueue = c;
			return;
		}
		a = c.lastBaseUpdate;
		null === a ? c.firstBaseUpdate = b : a.next = b;
		c.lastBaseUpdate = b;
	}
	function qh(a, b, c, d) {
		var e = a.updateQueue;
		jh = !1;
		var f = e.firstBaseUpdate, g = e.lastBaseUpdate, h = e.shared.pending;
		if (null !== h) {
			e.shared.pending = null;
			var k = h, l = k.next;
			k.next = null;
			null === g ? f = l : g.next = l;
			g = k;
			var m = a.alternate;
			null !== m && (m = m.updateQueue, h = m.lastBaseUpdate, h !== g && (null === h ? m.firstBaseUpdate = l : h.next = l, m.lastBaseUpdate = k));
		}
		if (null !== f) {
			var q = e.baseState;
			g = 0;
			m = l = k = null;
			h = f;
			do {
				var r = h.lane, y = h.eventTime;
				if ((d & r) === r) {
					null !== m && (m = m.next = {
						eventTime: y,
						lane: 0,
						tag: h.tag,
						payload: h.payload,
						callback: h.callback,
						next: null
					});
					a: {
						var n = a, t = h;
						r = b;
						y = c;
						switch (t.tag) {
							case 1:
								n = t.payload;
								if ("function" === typeof n) {
									q = n.call(y, q, r);
									break a;
								}
								q = n;
								break a;
							case 3: n.flags = n.flags & -65537 | 128;
							case 0:
								n = t.payload;
								r = "function" === typeof n ? n.call(y, q, r) : n;
								if (null === r || void 0 === r) break a;
								q = A({}, q, r);
								break a;
							case 2: jh = !0;
						}
					}
					null !== h.callback && 0 !== h.lane && (a.flags |= 64, r = e.effects, null === r ? e.effects = [h] : r.push(h));
				} else y = {
					eventTime: y,
					lane: r,
					tag: h.tag,
					payload: h.payload,
					callback: h.callback,
					next: null
				}, null === m ? (l = m = y, k = q) : m = m.next = y, g |= r;
				h = h.next;
				if (null === h) if (h = e.shared.pending, null === h) break;
				else r = h, h = r.next, r.next = null, e.lastBaseUpdate = r, e.shared.pending = null;
			} while (1);
			null === m && (k = q);
			e.baseState = k;
			e.firstBaseUpdate = l;
			e.lastBaseUpdate = m;
			b = e.shared.interleaved;
			if (null !== b) {
				e = b;
				do
					g |= e.lane, e = e.next;
				while (e !== b);
			} else null === f && (e.shared.lanes = 0);
			rh |= g;
			a.lanes = g;
			a.memoizedState = q;
		}
	}
	function sh(a, b, c) {
		a = b.effects;
		b.effects = null;
		if (null !== a) for (b = 0; b < a.length; b++) {
			var d = a[b], e = d.callback;
			if (null !== e) {
				d.callback = null;
				d = c;
				if ("function" !== typeof e) throw Error(p(191, e));
				e.call(d);
			}
		}
	}
	var th = {};
	var uh = Uf(th);
	var vh = Uf(th);
	var wh = Uf(th);
	function xh(a) {
		if (a === th) throw Error(p(174));
		return a;
	}
	function yh(a, b) {
		G(wh, b);
		G(vh, a);
		G(uh, th);
		a = b.nodeType;
		switch (a) {
			case 9:
			case 11:
				b = (b = b.documentElement) ? b.namespaceURI : lb(null, "");
				break;
			default: a = 8 === a ? b.parentNode : b, b = a.namespaceURI || null, a = a.tagName, b = lb(b, a);
		}
		E(uh);
		G(uh, b);
	}
	function zh() {
		E(uh);
		E(vh);
		E(wh);
	}
	function Ah(a) {
		xh(wh.current);
		var b = xh(uh.current);
		var c = lb(b, a.type);
		b !== c && (G(vh, a), G(uh, c));
	}
	function Bh(a) {
		vh.current === a && (E(uh), E(vh));
	}
	var L = Uf(0);
	function Ch(a) {
		for (var b = a; null !== b;) {
			if (13 === b.tag) {
				var c = b.memoizedState;
				if (null !== c && (c = c.dehydrated, null === c || "$?" === c.data || "$!" === c.data)) return b;
			} else if (19 === b.tag && void 0 !== b.memoizedProps.revealOrder) {
				if (0 !== (b.flags & 128)) return b;
			} else if (null !== b.child) {
				b.child.return = b;
				b = b.child;
				continue;
			}
			if (b === a) break;
			for (; null === b.sibling;) {
				if (null === b.return || b.return === a) return null;
				b = b.return;
			}
			b.sibling.return = b.return;
			b = b.sibling;
		}
		return null;
	}
	var Dh = [];
	function Eh() {
		for (var a = 0; a < Dh.length; a++) Dh[a]._workInProgressVersionPrimary = null;
		Dh.length = 0;
	}
	var Fh = ua.ReactCurrentDispatcher;
	var Gh = ua.ReactCurrentBatchConfig;
	var Hh = 0;
	var M = null;
	var N = null;
	var O = null;
	var Ih = !1;
	var Jh = !1;
	var Kh = 0;
	var Lh = 0;
	function P() {
		throw Error(p(321));
	}
	function Mh(a, b) {
		if (null === b) return !1;
		for (var c = 0; c < b.length && c < a.length; c++) if (!He(a[c], b[c])) return !1;
		return !0;
	}
	function Nh(a, b, c, d, e, f) {
		Hh = f;
		M = b;
		b.memoizedState = null;
		b.updateQueue = null;
		b.lanes = 0;
		Fh.current = null === a || null === a.memoizedState ? Oh : Ph;
		a = c(d, e);
		if (Jh) {
			f = 0;
			do {
				Jh = !1;
				Kh = 0;
				if (25 <= f) throw Error(p(301));
				f += 1;
				O = N = null;
				b.updateQueue = null;
				Fh.current = Qh;
				a = c(d, e);
			} while (Jh);
		}
		Fh.current = Rh;
		b = null !== N && null !== N.next;
		Hh = 0;
		O = N = M = null;
		Ih = !1;
		if (b) throw Error(p(300));
		return a;
	}
	function Sh() {
		var a = 0 !== Kh;
		Kh = 0;
		return a;
	}
	function Th() {
		var a = {
			memoizedState: null,
			baseState: null,
			baseQueue: null,
			queue: null,
			next: null
		};
		null === O ? M.memoizedState = O = a : O = O.next = a;
		return O;
	}
	function Uh() {
		if (null === N) {
			var a = M.alternate;
			a = null !== a ? a.memoizedState : null;
		} else a = N.next;
		var b = null === O ? M.memoizedState : O.next;
		if (null !== b) O = b, N = a;
		else {
			if (null === a) throw Error(p(310));
			N = a;
			a = {
				memoizedState: N.memoizedState,
				baseState: N.baseState,
				baseQueue: N.baseQueue,
				queue: N.queue,
				next: null
			};
			null === O ? M.memoizedState = O = a : O = O.next = a;
		}
		return O;
	}
	function Vh(a, b) {
		return "function" === typeof b ? b(a) : b;
	}
	function Wh(a) {
		var b = Uh(), c = b.queue;
		if (null === c) throw Error(p(311));
		c.lastRenderedReducer = a;
		var d = N, e = d.baseQueue, f = c.pending;
		if (null !== f) {
			if (null !== e) {
				var g = e.next;
				e.next = f.next;
				f.next = g;
			}
			d.baseQueue = e = f;
			c.pending = null;
		}
		if (null !== e) {
			f = e.next;
			d = d.baseState;
			var h = g = null, k = null, l = f;
			do {
				var m = l.lane;
				if ((Hh & m) === m) null !== k && (k = k.next = {
					lane: 0,
					action: l.action,
					hasEagerState: l.hasEagerState,
					eagerState: l.eagerState,
					next: null
				}), d = l.hasEagerState ? l.eagerState : a(d, l.action);
				else {
					var q = {
						lane: m,
						action: l.action,
						hasEagerState: l.hasEagerState,
						eagerState: l.eagerState,
						next: null
					};
					null === k ? (h = k = q, g = d) : k = k.next = q;
					M.lanes |= m;
					rh |= m;
				}
				l = l.next;
			} while (null !== l && l !== f);
			null === k ? g = d : k.next = h;
			He(d, b.memoizedState) || (dh = !0);
			b.memoizedState = d;
			b.baseState = g;
			b.baseQueue = k;
			c.lastRenderedState = d;
		}
		a = c.interleaved;
		if (null !== a) {
			e = a;
			do
				f = e.lane, M.lanes |= f, rh |= f, e = e.next;
			while (e !== a);
		} else null === e && (c.lanes = 0);
		return [b.memoizedState, c.dispatch];
	}
	function Xh(a) {
		var b = Uh(), c = b.queue;
		if (null === c) throw Error(p(311));
		c.lastRenderedReducer = a;
		var d = c.dispatch, e = c.pending, f = b.memoizedState;
		if (null !== e) {
			c.pending = null;
			var g = e = e.next;
			do
				f = a(f, g.action), g = g.next;
			while (g !== e);
			He(f, b.memoizedState) || (dh = !0);
			b.memoizedState = f;
			null === b.baseQueue && (b.baseState = f);
			c.lastRenderedState = f;
		}
		return [f, d];
	}
	function Yh() {}
	function Zh(a, b) {
		var c = M, d = Uh(), e = b(), f = !He(d.memoizedState, e);
		f && (d.memoizedState = e, dh = !0);
		d = d.queue;
		$h(ai.bind(null, c, d, a), [a]);
		if (d.getSnapshot !== b || f || null !== O && O.memoizedState.tag & 1) {
			c.flags |= 2048;
			bi(9, ci.bind(null, c, d, e, b), void 0, null);
			if (null === Q) throw Error(p(349));
			0 !== (Hh & 30) || di(c, b, e);
		}
		return e;
	}
	function di(a, b, c) {
		a.flags |= 16384;
		a = {
			getSnapshot: b,
			value: c
		};
		b = M.updateQueue;
		null === b ? (b = {
			lastEffect: null,
			stores: null
		}, M.updateQueue = b, b.stores = [a]) : (c = b.stores, null === c ? b.stores = [a] : c.push(a));
	}
	function ci(a, b, c, d) {
		b.value = c;
		b.getSnapshot = d;
		ei(b) && fi(a);
	}
	function ai(a, b, c) {
		return c(function() {
			ei(b) && fi(a);
		});
	}
	function ei(a) {
		var b = a.getSnapshot;
		a = a.value;
		try {
			var c = b();
			return !He(a, c);
		} catch (d) {
			return !0;
		}
	}
	function fi(a) {
		var b = ih(a, 1);
		null !== b && gi(b, a, 1, -1);
	}
	function hi(a) {
		var b = Th();
		"function" === typeof a && (a = a());
		b.memoizedState = b.baseState = a;
		a = {
			pending: null,
			interleaved: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: Vh,
			lastRenderedState: a
		};
		b.queue = a;
		a = a.dispatch = ii.bind(null, M, a);
		return [b.memoizedState, a];
	}
	function bi(a, b, c, d) {
		a = {
			tag: a,
			create: b,
			destroy: c,
			deps: d,
			next: null
		};
		b = M.updateQueue;
		null === b ? (b = {
			lastEffect: null,
			stores: null
		}, M.updateQueue = b, b.lastEffect = a.next = a) : (c = b.lastEffect, null === c ? b.lastEffect = a.next = a : (d = c.next, c.next = a, a.next = d, b.lastEffect = a));
		return a;
	}
	function ji() {
		return Uh().memoizedState;
	}
	function ki(a, b, c, d) {
		var e = Th();
		M.flags |= a;
		e.memoizedState = bi(1 | b, c, void 0, void 0 === d ? null : d);
	}
	function li(a, b, c, d) {
		var e = Uh();
		d = void 0 === d ? null : d;
		var f = void 0;
		if (null !== N) {
			var g = N.memoizedState;
			f = g.destroy;
			if (null !== d && Mh(d, g.deps)) {
				e.memoizedState = bi(b, c, f, d);
				return;
			}
		}
		M.flags |= a;
		e.memoizedState = bi(1 | b, c, f, d);
	}
	function mi(a, b) {
		return ki(8390656, 8, a, b);
	}
	function $h(a, b) {
		return li(2048, 8, a, b);
	}
	function ni(a, b) {
		return li(4, 2, a, b);
	}
	function oi(a, b) {
		return li(4, 4, a, b);
	}
	function pi(a, b) {
		if ("function" === typeof b) return a = a(), b(a), function() {
			b(null);
		};
		if (null !== b && void 0 !== b) return a = a(), b.current = a, function() {
			b.current = null;
		};
	}
	function qi(a, b, c) {
		c = null !== c && void 0 !== c ? c.concat([a]) : null;
		return li(4, 4, pi.bind(null, b, a), c);
	}
	function ri() {}
	function si(a, b) {
		var c = Uh();
		b = void 0 === b ? null : b;
		var d = c.memoizedState;
		if (null !== d && null !== b && Mh(b, d[1])) return d[0];
		c.memoizedState = [a, b];
		return a;
	}
	function ti(a, b) {
		var c = Uh();
		b = void 0 === b ? null : b;
		var d = c.memoizedState;
		if (null !== d && null !== b && Mh(b, d[1])) return d[0];
		a = a();
		c.memoizedState = [a, b];
		return a;
	}
	function ui(a, b, c) {
		if (0 === (Hh & 21)) return a.baseState && (a.baseState = !1, dh = !0), a.memoizedState = c;
		He(c, b) || (c = yc(), M.lanes |= c, rh |= c, a.baseState = !0);
		return b;
	}
	function vi(a, b) {
		var c = C;
		C = 0 !== c && 4 > c ? c : 4;
		a(!0);
		var d = Gh.transition;
		Gh.transition = {};
		try {
			a(!1), b();
		} finally {
			C = c, Gh.transition = d;
		}
	}
	function wi() {
		return Uh().memoizedState;
	}
	function xi(a, b, c) {
		var d = yi(a);
		c = {
			lane: d,
			action: c,
			hasEagerState: !1,
			eagerState: null,
			next: null
		};
		if (zi(a)) Ai(b, c);
		else if (c = hh(a, b, c, d), null !== c) {
			var e = R();
			gi(c, a, d, e);
			Bi(c, b, d);
		}
	}
	function ii(a, b, c) {
		var d = yi(a), e = {
			lane: d,
			action: c,
			hasEagerState: !1,
			eagerState: null,
			next: null
		};
		if (zi(a)) Ai(b, e);
		else {
			var f = a.alternate;
			if (0 === a.lanes && (null === f || 0 === f.lanes) && (f = b.lastRenderedReducer, null !== f)) try {
				var g = b.lastRenderedState, h = f(g, c);
				e.hasEagerState = !0;
				e.eagerState = h;
				if (He(h, g)) {
					var k = b.interleaved;
					null === k ? (e.next = e, gh(b)) : (e.next = k.next, k.next = e);
					b.interleaved = e;
					return;
				}
			} catch (l) {}
			c = hh(a, b, e, d);
			null !== c && (e = R(), gi(c, a, d, e), Bi(c, b, d));
		}
	}
	function zi(a) {
		var b = a.alternate;
		return a === M || null !== b && b === M;
	}
	function Ai(a, b) {
		Jh = Ih = !0;
		var c = a.pending;
		null === c ? b.next = b : (b.next = c.next, c.next = b);
		a.pending = b;
	}
	function Bi(a, b, c) {
		if (0 !== (c & 4194240)) {
			var d = b.lanes;
			d &= a.pendingLanes;
			c |= d;
			b.lanes = c;
			Cc(a, c);
		}
	}
	var Rh = {
		readContext: eh,
		useCallback: P,
		useContext: P,
		useEffect: P,
		useImperativeHandle: P,
		useInsertionEffect: P,
		useLayoutEffect: P,
		useMemo: P,
		useReducer: P,
		useRef: P,
		useState: P,
		useDebugValue: P,
		useDeferredValue: P,
		useTransition: P,
		useMutableSource: P,
		useSyncExternalStore: P,
		useId: P,
		unstable_isNewReconciler: !1
	};
	var Oh = {
		readContext: eh,
		useCallback: function(a, b) {
			Th().memoizedState = [a, void 0 === b ? null : b];
			return a;
		},
		useContext: eh,
		useEffect: mi,
		useImperativeHandle: function(a, b, c) {
			c = null !== c && void 0 !== c ? c.concat([a]) : null;
			return ki(4194308, 4, pi.bind(null, b, a), c);
		},
		useLayoutEffect: function(a, b) {
			return ki(4194308, 4, a, b);
		},
		useInsertionEffect: function(a, b) {
			return ki(4, 2, a, b);
		},
		useMemo: function(a, b) {
			var c = Th();
			b = void 0 === b ? null : b;
			a = a();
			c.memoizedState = [a, b];
			return a;
		},
		useReducer: function(a, b, c) {
			var d = Th();
			b = void 0 !== c ? c(b) : b;
			d.memoizedState = d.baseState = b;
			a = {
				pending: null,
				interleaved: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: a,
				lastRenderedState: b
			};
			d.queue = a;
			a = a.dispatch = xi.bind(null, M, a);
			return [d.memoizedState, a];
		},
		useRef: function(a) {
			var b = Th();
			a = { current: a };
			return b.memoizedState = a;
		},
		useState: hi,
		useDebugValue: ri,
		useDeferredValue: function(a) {
			return Th().memoizedState = a;
		},
		useTransition: function() {
			var a = hi(!1), b = a[0];
			a = vi.bind(null, a[1]);
			Th().memoizedState = a;
			return [b, a];
		},
		useMutableSource: function() {},
		useSyncExternalStore: function(a, b, c) {
			var d = M, e = Th();
			if (I) {
				if (void 0 === c) throw Error(p(407));
				c = c();
			} else {
				c = b();
				if (null === Q) throw Error(p(349));
				0 !== (Hh & 30) || di(d, b, c);
			}
			e.memoizedState = c;
			var f = {
				value: c,
				getSnapshot: b
			};
			e.queue = f;
			mi(ai.bind(null, d, f, a), [a]);
			d.flags |= 2048;
			bi(9, ci.bind(null, d, f, c, b), void 0, null);
			return c;
		},
		useId: function() {
			var a = Th(), b = Q.identifierPrefix;
			if (I) {
				var c = sg;
				var d = rg;
				c = (d & ~(1 << 32 - oc(d) - 1)).toString(32) + c;
				b = ":" + b + "R" + c;
				c = Kh++;
				0 < c && (b += "H" + c.toString(32));
				b += ":";
			} else c = Lh++, b = ":" + b + "r" + c.toString(32) + ":";
			return a.memoizedState = b;
		},
		unstable_isNewReconciler: !1
	};
	var Ph = {
		readContext: eh,
		useCallback: si,
		useContext: eh,
		useEffect: $h,
		useImperativeHandle: qi,
		useInsertionEffect: ni,
		useLayoutEffect: oi,
		useMemo: ti,
		useReducer: Wh,
		useRef: ji,
		useState: function() {
			return Wh(Vh);
		},
		useDebugValue: ri,
		useDeferredValue: function(a) {
			return ui(Uh(), N.memoizedState, a);
		},
		useTransition: function() {
			return [Wh(Vh)[0], Uh().memoizedState];
		},
		useMutableSource: Yh,
		useSyncExternalStore: Zh,
		useId: wi,
		unstable_isNewReconciler: !1
	};
	var Qh = {
		readContext: eh,
		useCallback: si,
		useContext: eh,
		useEffect: $h,
		useImperativeHandle: qi,
		useInsertionEffect: ni,
		useLayoutEffect: oi,
		useMemo: ti,
		useReducer: Xh,
		useRef: ji,
		useState: function() {
			return Xh(Vh);
		},
		useDebugValue: ri,
		useDeferredValue: function(a) {
			var b = Uh();
			return null === N ? b.memoizedState = a : ui(b, N.memoizedState, a);
		},
		useTransition: function() {
			return [Xh(Vh)[0], Uh().memoizedState];
		},
		useMutableSource: Yh,
		useSyncExternalStore: Zh,
		useId: wi,
		unstable_isNewReconciler: !1
	};
	function Ci(a, b) {
		if (a && a.defaultProps) {
			b = A({}, b);
			a = a.defaultProps;
			for (var c in a) void 0 === b[c] && (b[c] = a[c]);
			return b;
		}
		return b;
	}
	function Di(a, b, c, d) {
		b = a.memoizedState;
		c = c(d, b);
		c = null === c || void 0 === c ? b : A({}, b, c);
		a.memoizedState = c;
		0 === a.lanes && (a.updateQueue.baseState = c);
	}
	var Ei = {
		isMounted: function(a) {
			return (a = a._reactInternals) ? Vb(a) === a : !1;
		},
		enqueueSetState: function(a, b, c) {
			a = a._reactInternals;
			var d = R(), e = yi(a), f = mh(d, e);
			f.payload = b;
			void 0 !== c && null !== c && (f.callback = c);
			b = nh(a, f, e);
			null !== b && (gi(b, a, e, d), oh(b, a, e));
		},
		enqueueReplaceState: function(a, b, c) {
			a = a._reactInternals;
			var d = R(), e = yi(a), f = mh(d, e);
			f.tag = 1;
			f.payload = b;
			void 0 !== c && null !== c && (f.callback = c);
			b = nh(a, f, e);
			null !== b && (gi(b, a, e, d), oh(b, a, e));
		},
		enqueueForceUpdate: function(a, b) {
			a = a._reactInternals;
			var c = R(), d = yi(a), e = mh(c, d);
			e.tag = 2;
			void 0 !== b && null !== b && (e.callback = b);
			b = nh(a, e, d);
			null !== b && (gi(b, a, d, c), oh(b, a, d));
		}
	};
	function Fi(a, b, c, d, e, f, g) {
		a = a.stateNode;
		return "function" === typeof a.shouldComponentUpdate ? a.shouldComponentUpdate(d, f, g) : b.prototype && b.prototype.isPureReactComponent ? !Ie(c, d) || !Ie(e, f) : !0;
	}
	function Gi(a, b, c) {
		var d = !1, e = Vf;
		var f = b.contextType;
		"object" === typeof f && null !== f ? f = eh(f) : (e = Zf(b) ? Xf : H.current, d = b.contextTypes, f = (d = null !== d && void 0 !== d) ? Yf(a, e) : Vf);
		b = new b(c, f);
		a.memoizedState = null !== b.state && void 0 !== b.state ? b.state : null;
		b.updater = Ei;
		a.stateNode = b;
		b._reactInternals = a;
		d && (a = a.stateNode, a.__reactInternalMemoizedUnmaskedChildContext = e, a.__reactInternalMemoizedMaskedChildContext = f);
		return b;
	}
	function Hi(a, b, c, d) {
		a = b.state;
		"function" === typeof b.componentWillReceiveProps && b.componentWillReceiveProps(c, d);
		"function" === typeof b.UNSAFE_componentWillReceiveProps && b.UNSAFE_componentWillReceiveProps(c, d);
		b.state !== a && Ei.enqueueReplaceState(b, b.state, null);
	}
	function Ii(a, b, c, d) {
		var e = a.stateNode;
		e.props = c;
		e.state = a.memoizedState;
		e.refs = {};
		kh(a);
		var f = b.contextType;
		"object" === typeof f && null !== f ? e.context = eh(f) : (f = Zf(b) ? Xf : H.current, e.context = Yf(a, f));
		e.state = a.memoizedState;
		f = b.getDerivedStateFromProps;
		"function" === typeof f && (Di(a, b, f, c), e.state = a.memoizedState);
		"function" === typeof b.getDerivedStateFromProps || "function" === typeof e.getSnapshotBeforeUpdate || "function" !== typeof e.UNSAFE_componentWillMount && "function" !== typeof e.componentWillMount || (b = e.state, "function" === typeof e.componentWillMount && e.componentWillMount(), "function" === typeof e.UNSAFE_componentWillMount && e.UNSAFE_componentWillMount(), b !== e.state && Ei.enqueueReplaceState(e, e.state, null), qh(a, c, e, d), e.state = a.memoizedState);
		"function" === typeof e.componentDidMount && (a.flags |= 4194308);
	}
	function Ji(a, b) {
		try {
			var c = "", d = b;
			do
				c += Pa(d), d = d.return;
			while (d);
			var e = c;
		} catch (f) {
			e = "\nError generating stack: " + f.message + "\n" + f.stack;
		}
		return {
			value: a,
			source: b,
			stack: e,
			digest: null
		};
	}
	function Ki(a, b, c) {
		return {
			value: a,
			source: null,
			stack: null != c ? c : null,
			digest: null != b ? b : null
		};
	}
	function Li(a, b) {
		try {
			console.error(b.value);
		} catch (c) {
			setTimeout(function() {
				throw c;
			});
		}
	}
	var Mi = "function" === typeof WeakMap ? WeakMap : Map;
	function Ni(a, b, c) {
		c = mh(-1, c);
		c.tag = 3;
		c.payload = { element: null };
		var d = b.value;
		c.callback = function() {
			Oi || (Oi = !0, Pi = d);
			Li(a, b);
		};
		return c;
	}
	function Qi(a, b, c) {
		c = mh(-1, c);
		c.tag = 3;
		var d = a.type.getDerivedStateFromError;
		if ("function" === typeof d) {
			var e = b.value;
			c.payload = function() {
				return d(e);
			};
			c.callback = function() {
				Li(a, b);
			};
		}
		var f = a.stateNode;
		null !== f && "function" === typeof f.componentDidCatch && (c.callback = function() {
			Li(a, b);
			"function" !== typeof d && (null === Ri ? Ri = /* @__PURE__ */ new Set([this]) : Ri.add(this));
			var c = b.stack;
			this.componentDidCatch(b.value, { componentStack: null !== c ? c : "" });
		});
		return c;
	}
	function Si(a, b, c) {
		var d = a.pingCache;
		if (null === d) {
			d = a.pingCache = new Mi();
			var e = /* @__PURE__ */ new Set();
			d.set(b, e);
		} else e = d.get(b), void 0 === e && (e = /* @__PURE__ */ new Set(), d.set(b, e));
		e.has(c) || (e.add(c), a = Ti.bind(null, a, b, c), b.then(a, a));
	}
	function Ui(a) {
		do {
			var b;
			if (b = 13 === a.tag) b = a.memoizedState, b = null !== b ? null !== b.dehydrated ? !0 : !1 : !0;
			if (b) return a;
			a = a.return;
		} while (null !== a);
		return null;
	}
	function Vi(a, b, c, d, e) {
		if (0 === (a.mode & 1)) return a === b ? a.flags |= 65536 : (a.flags |= 128, c.flags |= 131072, c.flags &= -52805, 1 === c.tag && (null === c.alternate ? c.tag = 17 : (b = mh(-1, 1), b.tag = 2, nh(c, b, 1))), c.lanes |= 1), a;
		a.flags |= 65536;
		a.lanes = e;
		return a;
	}
	var Wi = ua.ReactCurrentOwner;
	var dh = !1;
	function Xi(a, b, c, d) {
		b.child = null === a ? Vg(b, null, c, d) : Ug(b, a.child, c, d);
	}
	function Yi(a, b, c, d, e) {
		c = c.render;
		var f = b.ref;
		ch(b, e);
		d = Nh(a, b, c, d, f, e);
		c = Sh();
		if (null !== a && !dh) return b.updateQueue = a.updateQueue, b.flags &= -2053, a.lanes &= ~e, Zi(a, b, e);
		I && c && vg(b);
		b.flags |= 1;
		Xi(a, b, d, e);
		return b.child;
	}
	function $i(a, b, c, d, e) {
		if (null === a) {
			var f = c.type;
			if ("function" === typeof f && !aj(f) && void 0 === f.defaultProps && null === c.compare && void 0 === c.defaultProps) return b.tag = 15, b.type = f, bj(a, b, f, d, e);
			a = Rg(c.type, null, d, b, b.mode, e);
			a.ref = b.ref;
			a.return = b;
			return b.child = a;
		}
		f = a.child;
		if (0 === (a.lanes & e)) {
			var g = f.memoizedProps;
			c = c.compare;
			c = null !== c ? c : Ie;
			if (c(g, d) && a.ref === b.ref) return Zi(a, b, e);
		}
		b.flags |= 1;
		a = Pg(f, d);
		a.ref = b.ref;
		a.return = b;
		return b.child = a;
	}
	function bj(a, b, c, d, e) {
		if (null !== a) {
			var f = a.memoizedProps;
			if (Ie(f, d) && a.ref === b.ref) if (dh = !1, b.pendingProps = d = f, 0 !== (a.lanes & e)) 0 !== (a.flags & 131072) && (dh = !0);
			else return b.lanes = a.lanes, Zi(a, b, e);
		}
		return cj(a, b, c, d, e);
	}
	function dj(a, b, c) {
		var d = b.pendingProps, e = d.children, f = null !== a ? a.memoizedState : null;
		if ("hidden" === d.mode) if (0 === (b.mode & 1)) b.memoizedState = {
			baseLanes: 0,
			cachePool: null,
			transitions: null
		}, G(ej, fj), fj |= c;
		else {
			if (0 === (c & 1073741824)) return a = null !== f ? f.baseLanes | c : c, b.lanes = b.childLanes = 1073741824, b.memoizedState = {
				baseLanes: a,
				cachePool: null,
				transitions: null
			}, b.updateQueue = null, G(ej, fj), fj |= a, null;
			b.memoizedState = {
				baseLanes: 0,
				cachePool: null,
				transitions: null
			};
			d = null !== f ? f.baseLanes : c;
			G(ej, fj);
			fj |= d;
		}
		else null !== f ? (d = f.baseLanes | c, b.memoizedState = null) : d = c, G(ej, fj), fj |= d;
		Xi(a, b, e, c);
		return b.child;
	}
	function gj(a, b) {
		var c = b.ref;
		if (null === a && null !== c || null !== a && a.ref !== c) b.flags |= 512, b.flags |= 2097152;
	}
	function cj(a, b, c, d, e) {
		var f = Zf(c) ? Xf : H.current;
		f = Yf(b, f);
		ch(b, e);
		c = Nh(a, b, c, d, f, e);
		d = Sh();
		if (null !== a && !dh) return b.updateQueue = a.updateQueue, b.flags &= -2053, a.lanes &= ~e, Zi(a, b, e);
		I && d && vg(b);
		b.flags |= 1;
		Xi(a, b, c, e);
		return b.child;
	}
	function hj(a, b, c, d, e) {
		if (Zf(c)) {
			var f = !0;
			cg(b);
		} else f = !1;
		ch(b, e);
		if (null === b.stateNode) ij(a, b), Gi(b, c, d), Ii(b, c, d, e), d = !0;
		else if (null === a) {
			var g = b.stateNode, h = b.memoizedProps;
			g.props = h;
			var k = g.context, l = c.contextType;
			"object" === typeof l && null !== l ? l = eh(l) : (l = Zf(c) ? Xf : H.current, l = Yf(b, l));
			var m = c.getDerivedStateFromProps, q = "function" === typeof m || "function" === typeof g.getSnapshotBeforeUpdate;
			q || "function" !== typeof g.UNSAFE_componentWillReceiveProps && "function" !== typeof g.componentWillReceiveProps || (h !== d || k !== l) && Hi(b, g, d, l);
			jh = !1;
			var r = b.memoizedState;
			g.state = r;
			qh(b, d, g, e);
			k = b.memoizedState;
			h !== d || r !== k || Wf.current || jh ? ("function" === typeof m && (Di(b, c, m, d), k = b.memoizedState), (h = jh || Fi(b, c, h, d, r, k, l)) ? (q || "function" !== typeof g.UNSAFE_componentWillMount && "function" !== typeof g.componentWillMount || ("function" === typeof g.componentWillMount && g.componentWillMount(), "function" === typeof g.UNSAFE_componentWillMount && g.UNSAFE_componentWillMount()), "function" === typeof g.componentDidMount && (b.flags |= 4194308)) : ("function" === typeof g.componentDidMount && (b.flags |= 4194308), b.memoizedProps = d, b.memoizedState = k), g.props = d, g.state = k, g.context = l, d = h) : ("function" === typeof g.componentDidMount && (b.flags |= 4194308), d = !1);
		} else {
			g = b.stateNode;
			lh(a, b);
			h = b.memoizedProps;
			l = b.type === b.elementType ? h : Ci(b.type, h);
			g.props = l;
			q = b.pendingProps;
			r = g.context;
			k = c.contextType;
			"object" === typeof k && null !== k ? k = eh(k) : (k = Zf(c) ? Xf : H.current, k = Yf(b, k));
			var y = c.getDerivedStateFromProps;
			(m = "function" === typeof y || "function" === typeof g.getSnapshotBeforeUpdate) || "function" !== typeof g.UNSAFE_componentWillReceiveProps && "function" !== typeof g.componentWillReceiveProps || (h !== q || r !== k) && Hi(b, g, d, k);
			jh = !1;
			r = b.memoizedState;
			g.state = r;
			qh(b, d, g, e);
			var n = b.memoizedState;
			h !== q || r !== n || Wf.current || jh ? ("function" === typeof y && (Di(b, c, y, d), n = b.memoizedState), (l = jh || Fi(b, c, l, d, r, n, k) || !1) ? (m || "function" !== typeof g.UNSAFE_componentWillUpdate && "function" !== typeof g.componentWillUpdate || ("function" === typeof g.componentWillUpdate && g.componentWillUpdate(d, n, k), "function" === typeof g.UNSAFE_componentWillUpdate && g.UNSAFE_componentWillUpdate(d, n, k)), "function" === typeof g.componentDidUpdate && (b.flags |= 4), "function" === typeof g.getSnapshotBeforeUpdate && (b.flags |= 1024)) : ("function" !== typeof g.componentDidUpdate || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 4), "function" !== typeof g.getSnapshotBeforeUpdate || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 1024), b.memoizedProps = d, b.memoizedState = n), g.props = d, g.state = n, g.context = k, d = l) : ("function" !== typeof g.componentDidUpdate || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 4), "function" !== typeof g.getSnapshotBeforeUpdate || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 1024), d = !1);
		}
		return jj(a, b, c, d, f, e);
	}
	function jj(a, b, c, d, e, f) {
		gj(a, b);
		var g = 0 !== (b.flags & 128);
		if (!d && !g) return e && dg(b, c, !1), Zi(a, b, f);
		d = b.stateNode;
		Wi.current = b;
		var h = g && "function" !== typeof c.getDerivedStateFromError ? null : d.render();
		b.flags |= 1;
		null !== a && g ? (b.child = Ug(b, a.child, null, f), b.child = Ug(b, null, h, f)) : Xi(a, b, h, f);
		b.memoizedState = d.state;
		e && dg(b, c, !0);
		return b.child;
	}
	function kj(a) {
		var b = a.stateNode;
		b.pendingContext ? ag(a, b.pendingContext, b.pendingContext !== b.context) : b.context && ag(a, b.context, !1);
		yh(a, b.containerInfo);
	}
	function lj(a, b, c, d, e) {
		Ig();
		Jg(e);
		b.flags |= 256;
		Xi(a, b, c, d);
		return b.child;
	}
	var mj = {
		dehydrated: null,
		treeContext: null,
		retryLane: 0
	};
	function nj(a) {
		return {
			baseLanes: a,
			cachePool: null,
			transitions: null
		};
	}
	function oj(a, b, c) {
		var d = b.pendingProps, e = L.current, f = !1, g = 0 !== (b.flags & 128), h;
		(h = g) || (h = null !== a && null === a.memoizedState ? !1 : 0 !== (e & 2));
		if (h) f = !0, b.flags &= -129;
		else if (null === a || null !== a.memoizedState) e |= 1;
		G(L, e & 1);
		if (null === a) {
			Eg(b);
			a = b.memoizedState;
			if (null !== a && (a = a.dehydrated, null !== a)) return 0 === (b.mode & 1) ? b.lanes = 1 : "$!" === a.data ? b.lanes = 8 : b.lanes = 1073741824, null;
			g = d.children;
			a = d.fallback;
			return f ? (d = b.mode, f = b.child, g = {
				mode: "hidden",
				children: g
			}, 0 === (d & 1) && null !== f ? (f.childLanes = 0, f.pendingProps = g) : f = pj(g, d, 0, null), a = Tg(a, d, c, null), f.return = b, a.return = b, f.sibling = a, b.child = f, b.child.memoizedState = nj(c), b.memoizedState = mj, a) : qj(b, g);
		}
		e = a.memoizedState;
		if (null !== e && (h = e.dehydrated, null !== h)) return rj(a, b, g, d, h, e, c);
		if (f) {
			f = d.fallback;
			g = b.mode;
			e = a.child;
			h = e.sibling;
			var k = {
				mode: "hidden",
				children: d.children
			};
			0 === (g & 1) && b.child !== e ? (d = b.child, d.childLanes = 0, d.pendingProps = k, b.deletions = null) : (d = Pg(e, k), d.subtreeFlags = e.subtreeFlags & 14680064);
			null !== h ? f = Pg(h, f) : (f = Tg(f, g, c, null), f.flags |= 2);
			f.return = b;
			d.return = b;
			d.sibling = f;
			b.child = d;
			d = f;
			f = b.child;
			g = a.child.memoizedState;
			g = null === g ? nj(c) : {
				baseLanes: g.baseLanes | c,
				cachePool: null,
				transitions: g.transitions
			};
			f.memoizedState = g;
			f.childLanes = a.childLanes & ~c;
			b.memoizedState = mj;
			return d;
		}
		f = a.child;
		a = f.sibling;
		d = Pg(f, {
			mode: "visible",
			children: d.children
		});
		0 === (b.mode & 1) && (d.lanes = c);
		d.return = b;
		d.sibling = null;
		null !== a && (c = b.deletions, null === c ? (b.deletions = [a], b.flags |= 16) : c.push(a));
		b.child = d;
		b.memoizedState = null;
		return d;
	}
	function qj(a, b) {
		b = pj({
			mode: "visible",
			children: b
		}, a.mode, 0, null);
		b.return = a;
		return a.child = b;
	}
	function sj(a, b, c, d) {
		null !== d && Jg(d);
		Ug(b, a.child, null, c);
		a = qj(b, b.pendingProps.children);
		a.flags |= 2;
		b.memoizedState = null;
		return a;
	}
	function rj(a, b, c, d, e, f, g) {
		if (c) {
			if (b.flags & 256) return b.flags &= -257, d = Ki(Error(p(422))), sj(a, b, g, d);
			if (null !== b.memoizedState) return b.child = a.child, b.flags |= 128, null;
			f = d.fallback;
			e = b.mode;
			d = pj({
				mode: "visible",
				children: d.children
			}, e, 0, null);
			f = Tg(f, e, g, null);
			f.flags |= 2;
			d.return = b;
			f.return = b;
			d.sibling = f;
			b.child = d;
			0 !== (b.mode & 1) && Ug(b, a.child, null, g);
			b.child.memoizedState = nj(g);
			b.memoizedState = mj;
			return f;
		}
		if (0 === (b.mode & 1)) return sj(a, b, g, null);
		if ("$!" === e.data) {
			d = e.nextSibling && e.nextSibling.dataset;
			if (d) var h = d.dgst;
			d = h;
			f = Error(p(419));
			d = Ki(f, d, void 0);
			return sj(a, b, g, d);
		}
		h = 0 !== (g & a.childLanes);
		if (dh || h) {
			d = Q;
			if (null !== d) {
				switch (g & -g) {
					case 4:
						e = 2;
						break;
					case 16:
						e = 8;
						break;
					case 64:
					case 128:
					case 256:
					case 512:
					case 1024:
					case 2048:
					case 4096:
					case 8192:
					case 16384:
					case 32768:
					case 65536:
					case 131072:
					case 262144:
					case 524288:
					case 1048576:
					case 2097152:
					case 4194304:
					case 8388608:
					case 16777216:
					case 33554432:
					case 67108864:
						e = 32;
						break;
					case 536870912:
						e = 268435456;
						break;
					default: e = 0;
				}
				e = 0 !== (e & (d.suspendedLanes | g)) ? 0 : e;
				0 !== e && e !== f.retryLane && (f.retryLane = e, ih(a, e), gi(d, a, e, -1));
			}
			tj();
			d = Ki(Error(p(421)));
			return sj(a, b, g, d);
		}
		if ("$?" === e.data) return b.flags |= 128, b.child = a.child, b = uj.bind(null, a), e._reactRetry = b, null;
		a = f.treeContext;
		yg = Lf(e.nextSibling);
		xg = b;
		I = !0;
		zg = null;
		null !== a && (og[pg++] = rg, og[pg++] = sg, og[pg++] = qg, rg = a.id, sg = a.overflow, qg = b);
		b = qj(b, d.children);
		b.flags |= 4096;
		return b;
	}
	function vj(a, b, c) {
		a.lanes |= b;
		var d = a.alternate;
		null !== d && (d.lanes |= b);
		bh(a.return, b, c);
	}
	function wj(a, b, c, d, e) {
		var f = a.memoizedState;
		null === f ? a.memoizedState = {
			isBackwards: b,
			rendering: null,
			renderingStartTime: 0,
			last: d,
			tail: c,
			tailMode: e
		} : (f.isBackwards = b, f.rendering = null, f.renderingStartTime = 0, f.last = d, f.tail = c, f.tailMode = e);
	}
	function xj(a, b, c) {
		var d = b.pendingProps, e = d.revealOrder, f = d.tail;
		Xi(a, b, d.children, c);
		d = L.current;
		if (0 !== (d & 2)) d = d & 1 | 2, b.flags |= 128;
		else {
			if (null !== a && 0 !== (a.flags & 128)) a: for (a = b.child; null !== a;) {
				if (13 === a.tag) null !== a.memoizedState && vj(a, c, b);
				else if (19 === a.tag) vj(a, c, b);
				else if (null !== a.child) {
					a.child.return = a;
					a = a.child;
					continue;
				}
				if (a === b) break a;
				for (; null === a.sibling;) {
					if (null === a.return || a.return === b) break a;
					a = a.return;
				}
				a.sibling.return = a.return;
				a = a.sibling;
			}
			d &= 1;
		}
		G(L, d);
		if (0 === (b.mode & 1)) b.memoizedState = null;
		else switch (e) {
			case "forwards":
				c = b.child;
				for (e = null; null !== c;) a = c.alternate, null !== a && null === Ch(a) && (e = c), c = c.sibling;
				c = e;
				null === c ? (e = b.child, b.child = null) : (e = c.sibling, c.sibling = null);
				wj(b, !1, e, c, f);
				break;
			case "backwards":
				c = null;
				e = b.child;
				for (b.child = null; null !== e;) {
					a = e.alternate;
					if (null !== a && null === Ch(a)) {
						b.child = e;
						break;
					}
					a = e.sibling;
					e.sibling = c;
					c = e;
					e = a;
				}
				wj(b, !0, c, null, f);
				break;
			case "together":
				wj(b, !1, null, null, void 0);
				break;
			default: b.memoizedState = null;
		}
		return b.child;
	}
	function ij(a, b) {
		0 === (b.mode & 1) && null !== a && (a.alternate = null, b.alternate = null, b.flags |= 2);
	}
	function Zi(a, b, c) {
		null !== a && (b.dependencies = a.dependencies);
		rh |= b.lanes;
		if (0 === (c & b.childLanes)) return null;
		if (null !== a && b.child !== a.child) throw Error(p(153));
		if (null !== b.child) {
			a = b.child;
			c = Pg(a, a.pendingProps);
			b.child = c;
			for (c.return = b; null !== a.sibling;) a = a.sibling, c = c.sibling = Pg(a, a.pendingProps), c.return = b;
			c.sibling = null;
		}
		return b.child;
	}
	function yj(a, b, c) {
		switch (b.tag) {
			case 3:
				kj(b);
				Ig();
				break;
			case 5:
				Ah(b);
				break;
			case 1:
				Zf(b.type) && cg(b);
				break;
			case 4:
				yh(b, b.stateNode.containerInfo);
				break;
			case 10:
				var d = b.type._context, e = b.memoizedProps.value;
				G(Wg, d._currentValue);
				d._currentValue = e;
				break;
			case 13:
				d = b.memoizedState;
				if (null !== d) {
					if (null !== d.dehydrated) return G(L, L.current & 1), b.flags |= 128, null;
					if (0 !== (c & b.child.childLanes)) return oj(a, b, c);
					G(L, L.current & 1);
					a = Zi(a, b, c);
					return null !== a ? a.sibling : null;
				}
				G(L, L.current & 1);
				break;
			case 19:
				d = 0 !== (c & b.childLanes);
				if (0 !== (a.flags & 128)) {
					if (d) return xj(a, b, c);
					b.flags |= 128;
				}
				e = b.memoizedState;
				null !== e && (e.rendering = null, e.tail = null, e.lastEffect = null);
				G(L, L.current);
				if (d) break;
				else return null;
			case 22:
			case 23: return b.lanes = 0, dj(a, b, c);
		}
		return Zi(a, b, c);
	}
	var zj = function(a, b) {
		for (var c = b.child; null !== c;) {
			if (5 === c.tag || 6 === c.tag) a.appendChild(c.stateNode);
			else if (4 !== c.tag && null !== c.child) {
				c.child.return = c;
				c = c.child;
				continue;
			}
			if (c === b) break;
			for (; null === c.sibling;) {
				if (null === c.return || c.return === b) return;
				c = c.return;
			}
			c.sibling.return = c.return;
			c = c.sibling;
		}
	};
	var Bj = function(a, b, c, d) {
		var e = a.memoizedProps;
		if (e !== d) {
			a = b.stateNode;
			xh(uh.current);
			var f = null;
			switch (c) {
				case "input":
					e = Ya(a, e);
					d = Ya(a, d);
					f = [];
					break;
				case "select":
					e = A({}, e, { value: void 0 });
					d = A({}, d, { value: void 0 });
					f = [];
					break;
				case "textarea":
					e = gb(a, e);
					d = gb(a, d);
					f = [];
					break;
				default: "function" !== typeof e.onClick && "function" === typeof d.onClick && (a.onclick = Bf);
			}
			ub(c, d);
			var g;
			c = null;
			for (l in e) if (!d.hasOwnProperty(l) && e.hasOwnProperty(l) && null != e[l]) if ("style" === l) {
				var h = e[l];
				for (g in h) h.hasOwnProperty(g) && (c || (c = {}), c[g] = "");
			} else "dangerouslySetInnerHTML" !== l && "children" !== l && "suppressContentEditableWarning" !== l && "suppressHydrationWarning" !== l && "autoFocus" !== l && (ea.hasOwnProperty(l) ? f || (f = []) : (f = f || []).push(l, null));
			for (l in d) {
				var k = d[l];
				h = null != e ? e[l] : void 0;
				if (d.hasOwnProperty(l) && k !== h && (null != k || null != h)) if ("style" === l) if (h) {
					for (g in h) !h.hasOwnProperty(g) || k && k.hasOwnProperty(g) || (c || (c = {}), c[g] = "");
					for (g in k) k.hasOwnProperty(g) && h[g] !== k[g] && (c || (c = {}), c[g] = k[g]);
				} else c || (f || (f = []), f.push(l, c)), c = k;
				else "dangerouslySetInnerHTML" === l ? (k = k ? k.__html : void 0, h = h ? h.__html : void 0, null != k && h !== k && (f = f || []).push(l, k)) : "children" === l ? "string" !== typeof k && "number" !== typeof k || (f = f || []).push(l, "" + k) : "suppressContentEditableWarning" !== l && "suppressHydrationWarning" !== l && (ea.hasOwnProperty(l) ? (null != k && "onScroll" === l && D("scroll", a), f || h === k || (f = [])) : (f = f || []).push(l, k));
			}
			c && (f = f || []).push("style", c);
			var l = f;
			if (b.updateQueue = l) b.flags |= 4;
		}
	};
	var Cj = function(a, b, c, d) {
		c !== d && (b.flags |= 4);
	};
	function Dj(a, b) {
		if (!I) switch (a.tailMode) {
			case "hidden":
				b = a.tail;
				for (var c = null; null !== b;) null !== b.alternate && (c = b), b = b.sibling;
				null === c ? a.tail = null : c.sibling = null;
				break;
			case "collapsed":
				c = a.tail;
				for (var d = null; null !== c;) null !== c.alternate && (d = c), c = c.sibling;
				null === d ? b || null === a.tail ? a.tail = null : a.tail.sibling = null : d.sibling = null;
		}
	}
	function S(a) {
		var b = null !== a.alternate && a.alternate.child === a.child, c = 0, d = 0;
		if (b) for (var e = a.child; null !== e;) c |= e.lanes | e.childLanes, d |= e.subtreeFlags & 14680064, d |= e.flags & 14680064, e.return = a, e = e.sibling;
		else for (e = a.child; null !== e;) c |= e.lanes | e.childLanes, d |= e.subtreeFlags, d |= e.flags, e.return = a, e = e.sibling;
		a.subtreeFlags |= d;
		a.childLanes = c;
		return b;
	}
	function Ej(a, b, c) {
		var d = b.pendingProps;
		wg(b);
		switch (b.tag) {
			case 2:
			case 16:
			case 15:
			case 0:
			case 11:
			case 7:
			case 8:
			case 12:
			case 9:
			case 14: return S(b), null;
			case 1: return Zf(b.type) && $f(), S(b), null;
			case 3:
				d = b.stateNode;
				zh();
				E(Wf);
				E(H);
				Eh();
				d.pendingContext && (d.context = d.pendingContext, d.pendingContext = null);
				if (null === a || null === a.child) Gg(b) ? b.flags |= 4 : null === a || a.memoizedState.isDehydrated && 0 === (b.flags & 256) || (b.flags |= 1024, null !== zg && (Fj(zg), zg = null));
				S(b);
				return null;
			case 5:
				Bh(b);
				var e = xh(wh.current);
				c = b.type;
				if (null !== a && null != b.stateNode) Bj(a, b, c, d, e), a.ref !== b.ref && (b.flags |= 512, b.flags |= 2097152);
				else {
					if (!d) {
						if (null === b.stateNode) throw Error(p(166));
						S(b);
						return null;
					}
					a = xh(uh.current);
					if (Gg(b)) {
						d = b.stateNode;
						c = b.type;
						var f = b.memoizedProps;
						d[Of] = b;
						d[Pf] = f;
						a = 0 !== (b.mode & 1);
						switch (c) {
							case "dialog":
								D("cancel", d);
								D("close", d);
								break;
							case "iframe":
							case "object":
							case "embed":
								D("load", d);
								break;
							case "video":
							case "audio":
								for (e = 0; e < lf.length; e++) D(lf[e], d);
								break;
							case "source":
								D("error", d);
								break;
							case "img":
							case "image":
							case "link":
								D("error", d);
								D("load", d);
								break;
							case "details":
								D("toggle", d);
								break;
							case "input":
								Za(d, f);
								D("invalid", d);
								break;
							case "select":
								d._wrapperState = { wasMultiple: !!f.multiple };
								D("invalid", d);
								break;
							case "textarea": hb(d, f), D("invalid", d);
						}
						ub(c, f);
						e = null;
						for (var g in f) if (f.hasOwnProperty(g)) {
							var h = f[g];
							"children" === g ? "string" === typeof h ? d.textContent !== h && (!0 !== f.suppressHydrationWarning && Af(d.textContent, h, a), e = ["children", h]) : "number" === typeof h && d.textContent !== "" + h && (!0 !== f.suppressHydrationWarning && Af(d.textContent, h, a), e = ["children", "" + h]) : ea.hasOwnProperty(g) && null != h && "onScroll" === g && D("scroll", d);
						}
						switch (c) {
							case "input":
								Va(d);
								db(d, f, !0);
								break;
							case "textarea":
								Va(d);
								jb(d);
								break;
							case "select":
							case "option": break;
							default: "function" === typeof f.onClick && (d.onclick = Bf);
						}
						d = e;
						b.updateQueue = d;
						null !== d && (b.flags |= 4);
					} else {
						g = 9 === e.nodeType ? e : e.ownerDocument;
						"http://www.w3.org/1999/xhtml" === a && (a = kb(c));
						"http://www.w3.org/1999/xhtml" === a ? "script" === c ? (a = g.createElement("div"), a.innerHTML = "<script><\/script>", a = a.removeChild(a.firstChild)) : "string" === typeof d.is ? a = g.createElement(c, { is: d.is }) : (a = g.createElement(c), "select" === c && (g = a, d.multiple ? g.multiple = !0 : d.size && (g.size = d.size))) : a = g.createElementNS(a, c);
						a[Of] = b;
						a[Pf] = d;
						zj(a, b, !1, !1);
						b.stateNode = a;
						a: {
							g = vb(c, d);
							switch (c) {
								case "dialog":
									D("cancel", a);
									D("close", a);
									e = d;
									break;
								case "iframe":
								case "object":
								case "embed":
									D("load", a);
									e = d;
									break;
								case "video":
								case "audio":
									for (e = 0; e < lf.length; e++) D(lf[e], a);
									e = d;
									break;
								case "source":
									D("error", a);
									e = d;
									break;
								case "img":
								case "image":
								case "link":
									D("error", a);
									D("load", a);
									e = d;
									break;
								case "details":
									D("toggle", a);
									e = d;
									break;
								case "input":
									Za(a, d);
									e = Ya(a, d);
									D("invalid", a);
									break;
								case "option":
									e = d;
									break;
								case "select":
									a._wrapperState = { wasMultiple: !!d.multiple };
									e = A({}, d, { value: void 0 });
									D("invalid", a);
									break;
								case "textarea":
									hb(a, d);
									e = gb(a, d);
									D("invalid", a);
									break;
								default: e = d;
							}
							ub(c, e);
							h = e;
							for (f in h) if (h.hasOwnProperty(f)) {
								var k = h[f];
								"style" === f ? sb(a, k) : "dangerouslySetInnerHTML" === f ? (k = k ? k.__html : void 0, null != k && nb(a, k)) : "children" === f ? "string" === typeof k ? ("textarea" !== c || "" !== k) && ob(a, k) : "number" === typeof k && ob(a, "" + k) : "suppressContentEditableWarning" !== f && "suppressHydrationWarning" !== f && "autoFocus" !== f && (ea.hasOwnProperty(f) ? null != k && "onScroll" === f && D("scroll", a) : null != k && ta(a, f, k, g));
							}
							switch (c) {
								case "input":
									Va(a);
									db(a, d, !1);
									break;
								case "textarea":
									Va(a);
									jb(a);
									break;
								case "option":
									null != d.value && a.setAttribute("value", "" + Sa(d.value));
									break;
								case "select":
									a.multiple = !!d.multiple;
									f = d.value;
									null != f ? fb(a, !!d.multiple, f, !1) : null != d.defaultValue && fb(a, !!d.multiple, d.defaultValue, !0);
									break;
								default: "function" === typeof e.onClick && (a.onclick = Bf);
							}
							switch (c) {
								case "button":
								case "input":
								case "select":
								case "textarea":
									d = !!d.autoFocus;
									break a;
								case "img":
									d = !0;
									break a;
								default: d = !1;
							}
						}
						d && (b.flags |= 4);
					}
					null !== b.ref && (b.flags |= 512, b.flags |= 2097152);
				}
				S(b);
				return null;
			case 6:
				if (a && null != b.stateNode) Cj(a, b, a.memoizedProps, d);
				else {
					if ("string" !== typeof d && null === b.stateNode) throw Error(p(166));
					c = xh(wh.current);
					xh(uh.current);
					if (Gg(b)) {
						d = b.stateNode;
						c = b.memoizedProps;
						d[Of] = b;
						if (f = d.nodeValue !== c) {
							if (a = xg, null !== a) switch (a.tag) {
								case 3:
									Af(d.nodeValue, c, 0 !== (a.mode & 1));
									break;
								case 5: !0 !== a.memoizedProps.suppressHydrationWarning && Af(d.nodeValue, c, 0 !== (a.mode & 1));
							}
						}
						f && (b.flags |= 4);
					} else d = (9 === c.nodeType ? c : c.ownerDocument).createTextNode(d), d[Of] = b, b.stateNode = d;
				}
				S(b);
				return null;
			case 13:
				E(L);
				d = b.memoizedState;
				if (null === a || null !== a.memoizedState && null !== a.memoizedState.dehydrated) {
					if (I && null !== yg && 0 !== (b.mode & 1) && 0 === (b.flags & 128)) Hg(), Ig(), b.flags |= 98560, f = !1;
					else if (f = Gg(b), null !== d && null !== d.dehydrated) {
						if (null === a) {
							if (!f) throw Error(p(318));
							f = b.memoizedState;
							f = null !== f ? f.dehydrated : null;
							if (!f) throw Error(p(317));
							f[Of] = b;
						} else Ig(), 0 === (b.flags & 128) && (b.memoizedState = null), b.flags |= 4;
						S(b);
						f = !1;
					} else null !== zg && (Fj(zg), zg = null), f = !0;
					if (!f) return b.flags & 65536 ? b : null;
				}
				if (0 !== (b.flags & 128)) return b.lanes = c, b;
				d = null !== d;
				d !== (null !== a && null !== a.memoizedState) && d && (b.child.flags |= 8192, 0 !== (b.mode & 1) && (null === a || 0 !== (L.current & 1) ? 0 === T && (T = 3) : tj()));
				null !== b.updateQueue && (b.flags |= 4);
				S(b);
				return null;
			case 4: return zh(), null === a && sf(b.stateNode.containerInfo), S(b), null;
			case 10: return ah(b.type._context), S(b), null;
			case 17: return Zf(b.type) && $f(), S(b), null;
			case 19:
				E(L);
				f = b.memoizedState;
				if (null === f) return S(b), null;
				d = 0 !== (b.flags & 128);
				g = f.rendering;
				if (null === g) if (d) Dj(f, !1);
				else {
					if (0 !== T || null !== a && 0 !== (a.flags & 128)) for (a = b.child; null !== a;) {
						g = Ch(a);
						if (null !== g) {
							b.flags |= 128;
							Dj(f, !1);
							d = g.updateQueue;
							null !== d && (b.updateQueue = d, b.flags |= 4);
							b.subtreeFlags = 0;
							d = c;
							for (c = b.child; null !== c;) f = c, a = d, f.flags &= 14680066, g = f.alternate, null === g ? (f.childLanes = 0, f.lanes = a, f.child = null, f.subtreeFlags = 0, f.memoizedProps = null, f.memoizedState = null, f.updateQueue = null, f.dependencies = null, f.stateNode = null) : (f.childLanes = g.childLanes, f.lanes = g.lanes, f.child = g.child, f.subtreeFlags = 0, f.deletions = null, f.memoizedProps = g.memoizedProps, f.memoizedState = g.memoizedState, f.updateQueue = g.updateQueue, f.type = g.type, a = g.dependencies, f.dependencies = null === a ? null : {
								lanes: a.lanes,
								firstContext: a.firstContext
							}), c = c.sibling;
							G(L, L.current & 1 | 2);
							return b.child;
						}
						a = a.sibling;
					}
					null !== f.tail && B() > Gj && (b.flags |= 128, d = !0, Dj(f, !1), b.lanes = 4194304);
				}
				else {
					if (!d) if (a = Ch(g), null !== a) {
						if (b.flags |= 128, d = !0, c = a.updateQueue, null !== c && (b.updateQueue = c, b.flags |= 4), Dj(f, !0), null === f.tail && "hidden" === f.tailMode && !g.alternate && !I) return S(b), null;
					} else 2 * B() - f.renderingStartTime > Gj && 1073741824 !== c && (b.flags |= 128, d = !0, Dj(f, !1), b.lanes = 4194304);
					f.isBackwards ? (g.sibling = b.child, b.child = g) : (c = f.last, null !== c ? c.sibling = g : b.child = g, f.last = g);
				}
				if (null !== f.tail) return b = f.tail, f.rendering = b, f.tail = b.sibling, f.renderingStartTime = B(), b.sibling = null, c = L.current, G(L, d ? c & 1 | 2 : c & 1), b;
				S(b);
				return null;
			case 22:
			case 23: return Hj(), d = null !== b.memoizedState, null !== a && null !== a.memoizedState !== d && (b.flags |= 8192), d && 0 !== (b.mode & 1) ? 0 !== (fj & 1073741824) && (S(b), b.subtreeFlags & 6 && (b.flags |= 8192)) : S(b), null;
			case 24: return null;
			case 25: return null;
		}
		throw Error(p(156, b.tag));
	}
	function Ij(a, b) {
		wg(b);
		switch (b.tag) {
			case 1: return Zf(b.type) && $f(), a = b.flags, a & 65536 ? (b.flags = a & -65537 | 128, b) : null;
			case 3: return zh(), E(Wf), E(H), Eh(), a = b.flags, 0 !== (a & 65536) && 0 === (a & 128) ? (b.flags = a & -65537 | 128, b) : null;
			case 5: return Bh(b), null;
			case 13:
				E(L);
				a = b.memoizedState;
				if (null !== a && null !== a.dehydrated) {
					if (null === b.alternate) throw Error(p(340));
					Ig();
				}
				a = b.flags;
				return a & 65536 ? (b.flags = a & -65537 | 128, b) : null;
			case 19: return E(L), null;
			case 4: return zh(), null;
			case 10: return ah(b.type._context), null;
			case 22:
			case 23: return Hj(), null;
			case 24: return null;
			default: return null;
		}
	}
	var Jj = !1;
	var U = !1;
	var Kj = "function" === typeof WeakSet ? WeakSet : Set;
	var V = null;
	function Lj(a, b) {
		var c = a.ref;
		if (null !== c) if ("function" === typeof c) try {
			c(null);
		} catch (d) {
			W(a, b, d);
		}
		else c.current = null;
	}
	function Mj(a, b, c) {
		try {
			c();
		} catch (d) {
			W(a, b, d);
		}
	}
	var Nj = !1;
	function Oj(a, b) {
		Cf = dd;
		a = Me();
		if (Ne(a)) {
			if ("selectionStart" in a) var c = {
				start: a.selectionStart,
				end: a.selectionEnd
			};
			else a: {
				c = (c = a.ownerDocument) && c.defaultView || window;
				var d = c.getSelection && c.getSelection();
				if (d && 0 !== d.rangeCount) {
					c = d.anchorNode;
					var e = d.anchorOffset, f = d.focusNode;
					d = d.focusOffset;
					try {
						c.nodeType, f.nodeType;
					} catch (F) {
						c = null;
						break a;
					}
					var g = 0, h = -1, k = -1, l = 0, m = 0, q = a, r = null;
					b: for (;;) {
						for (var y;;) {
							q !== c || 0 !== e && 3 !== q.nodeType || (h = g + e);
							q !== f || 0 !== d && 3 !== q.nodeType || (k = g + d);
							3 === q.nodeType && (g += q.nodeValue.length);
							if (null === (y = q.firstChild)) break;
							r = q;
							q = y;
						}
						for (;;) {
							if (q === a) break b;
							r === c && ++l === e && (h = g);
							r === f && ++m === d && (k = g);
							if (null !== (y = q.nextSibling)) break;
							q = r;
							r = q.parentNode;
						}
						q = y;
					}
					c = -1 === h || -1 === k ? null : {
						start: h,
						end: k
					};
				} else c = null;
			}
			c = c || {
				start: 0,
				end: 0
			};
		} else c = null;
		Df = {
			focusedElem: a,
			selectionRange: c
		};
		dd = !1;
		for (V = b; null !== V;) if (b = V, a = b.child, 0 !== (b.subtreeFlags & 1028) && null !== a) a.return = b, V = a;
		else for (; null !== V;) {
			b = V;
			try {
				var n = b.alternate;
				if (0 !== (b.flags & 1024)) switch (b.tag) {
					case 0:
					case 11:
					case 15: break;
					case 1:
						if (null !== n) {
							var t = n.memoizedProps, J = n.memoizedState, x = b.stateNode;
							x.__reactInternalSnapshotBeforeUpdate = x.getSnapshotBeforeUpdate(b.elementType === b.type ? t : Ci(b.type, t), J);
						}
						break;
					case 3:
						var u = b.stateNode.containerInfo;
						1 === u.nodeType ? u.textContent = "" : 9 === u.nodeType && u.documentElement && u.removeChild(u.documentElement);
						break;
					case 5:
					case 6:
					case 4:
					case 17: break;
					default: throw Error(p(163));
				}
			} catch (F) {
				W(b, b.return, F);
			}
			a = b.sibling;
			if (null !== a) {
				a.return = b.return;
				V = a;
				break;
			}
			V = b.return;
		}
		n = Nj;
		Nj = !1;
		return n;
	}
	function Pj(a, b, c) {
		var d = b.updateQueue;
		d = null !== d ? d.lastEffect : null;
		if (null !== d) {
			var e = d = d.next;
			do {
				if ((e.tag & a) === a) {
					var f = e.destroy;
					e.destroy = void 0;
					void 0 !== f && Mj(b, c, f);
				}
				e = e.next;
			} while (e !== d);
		}
	}
	function Qj(a, b) {
		b = b.updateQueue;
		b = null !== b ? b.lastEffect : null;
		if (null !== b) {
			var c = b = b.next;
			do {
				if ((c.tag & a) === a) {
					var d = c.create;
					c.destroy = d();
				}
				c = c.next;
			} while (c !== b);
		}
	}
	function Rj(a) {
		var b = a.ref;
		if (null !== b) {
			var c = a.stateNode;
			switch (a.tag) {
				case 5:
					a = c;
					break;
				default: a = c;
			}
			"function" === typeof b ? b(a) : b.current = a;
		}
	}
	function Sj(a) {
		var b = a.alternate;
		null !== b && (a.alternate = null, Sj(b));
		a.child = null;
		a.deletions = null;
		a.sibling = null;
		5 === a.tag && (b = a.stateNode, null !== b && (delete b[Of], delete b[Pf], delete b[of], delete b[Qf], delete b[Rf]));
		a.stateNode = null;
		a.return = null;
		a.dependencies = null;
		a.memoizedProps = null;
		a.memoizedState = null;
		a.pendingProps = null;
		a.stateNode = null;
		a.updateQueue = null;
	}
	function Tj(a) {
		return 5 === a.tag || 3 === a.tag || 4 === a.tag;
	}
	function Uj(a) {
		a: for (;;) {
			for (; null === a.sibling;) {
				if (null === a.return || Tj(a.return)) return null;
				a = a.return;
			}
			a.sibling.return = a.return;
			for (a = a.sibling; 5 !== a.tag && 6 !== a.tag && 18 !== a.tag;) {
				if (a.flags & 2) continue a;
				if (null === a.child || 4 === a.tag) continue a;
				else a.child.return = a, a = a.child;
			}
			if (!(a.flags & 2)) return a.stateNode;
		}
	}
	function Vj(a, b, c) {
		var d = a.tag;
		if (5 === d || 6 === d) a = a.stateNode, b ? 8 === c.nodeType ? c.parentNode.insertBefore(a, b) : c.insertBefore(a, b) : (8 === c.nodeType ? (b = c.parentNode, b.insertBefore(a, c)) : (b = c, b.appendChild(a)), c = c._reactRootContainer, null !== c && void 0 !== c || null !== b.onclick || (b.onclick = Bf));
		else if (4 !== d && (a = a.child, null !== a)) for (Vj(a, b, c), a = a.sibling; null !== a;) Vj(a, b, c), a = a.sibling;
	}
	function Wj(a, b, c) {
		var d = a.tag;
		if (5 === d || 6 === d) a = a.stateNode, b ? c.insertBefore(a, b) : c.appendChild(a);
		else if (4 !== d && (a = a.child, null !== a)) for (Wj(a, b, c), a = a.sibling; null !== a;) Wj(a, b, c), a = a.sibling;
	}
	var X = null;
	var Xj = !1;
	function Yj(a, b, c) {
		for (c = c.child; null !== c;) Zj(a, b, c), c = c.sibling;
	}
	function Zj(a, b, c) {
		if (lc && "function" === typeof lc.onCommitFiberUnmount) try {
			lc.onCommitFiberUnmount(kc, c);
		} catch (h) {}
		switch (c.tag) {
			case 5: U || Lj(c, b);
			case 6:
				var d = X, e = Xj;
				X = null;
				Yj(a, b, c);
				X = d;
				Xj = e;
				null !== X && (Xj ? (a = X, c = c.stateNode, 8 === a.nodeType ? a.parentNode.removeChild(c) : a.removeChild(c)) : X.removeChild(c.stateNode));
				break;
			case 18:
				null !== X && (Xj ? (a = X, c = c.stateNode, 8 === a.nodeType ? Kf(a.parentNode, c) : 1 === a.nodeType && Kf(a, c), bd(a)) : Kf(X, c.stateNode));
				break;
			case 4:
				d = X;
				e = Xj;
				X = c.stateNode.containerInfo;
				Xj = !0;
				Yj(a, b, c);
				X = d;
				Xj = e;
				break;
			case 0:
			case 11:
			case 14:
			case 15:
				if (!U && (d = c.updateQueue, null !== d && (d = d.lastEffect, null !== d))) {
					e = d = d.next;
					do {
						var f = e, g = f.destroy;
						f = f.tag;
						void 0 !== g && (0 !== (f & 2) ? Mj(c, b, g) : 0 !== (f & 4) && Mj(c, b, g));
						e = e.next;
					} while (e !== d);
				}
				Yj(a, b, c);
				break;
			case 1:
				if (!U && (Lj(c, b), d = c.stateNode, "function" === typeof d.componentWillUnmount)) try {
					d.props = c.memoizedProps, d.state = c.memoizedState, d.componentWillUnmount();
				} catch (h) {
					W(c, b, h);
				}
				Yj(a, b, c);
				break;
			case 21:
				Yj(a, b, c);
				break;
			case 22:
				c.mode & 1 ? (U = (d = U) || null !== c.memoizedState, Yj(a, b, c), U = d) : Yj(a, b, c);
				break;
			default: Yj(a, b, c);
		}
	}
	function ak(a) {
		var b = a.updateQueue;
		if (null !== b) {
			a.updateQueue = null;
			var c = a.stateNode;
			null === c && (c = a.stateNode = new Kj());
			b.forEach(function(b) {
				var d = bk.bind(null, a, b);
				c.has(b) || (c.add(b), b.then(d, d));
			});
		}
	}
	function ck(a, b) {
		var c = b.deletions;
		if (null !== c) for (var d = 0; d < c.length; d++) {
			var e = c[d];
			try {
				var f = a, g = b, h = g;
				a: for (; null !== h;) {
					switch (h.tag) {
						case 5:
							X = h.stateNode;
							Xj = !1;
							break a;
						case 3:
							X = h.stateNode.containerInfo;
							Xj = !0;
							break a;
						case 4:
							X = h.stateNode.containerInfo;
							Xj = !0;
							break a;
					}
					h = h.return;
				}
				if (null === X) throw Error(p(160));
				Zj(f, g, e);
				X = null;
				Xj = !1;
				var k = e.alternate;
				null !== k && (k.return = null);
				e.return = null;
			} catch (l) {
				W(e, b, l);
			}
		}
		if (b.subtreeFlags & 12854) for (b = b.child; null !== b;) dk(b, a), b = b.sibling;
	}
	function dk(a, b) {
		var c = a.alternate, d = a.flags;
		switch (a.tag) {
			case 0:
			case 11:
			case 14:
			case 15:
				ck(b, a);
				ek(a);
				if (d & 4) {
					try {
						Pj(3, a, a.return), Qj(3, a);
					} catch (t) {
						W(a, a.return, t);
					}
					try {
						Pj(5, a, a.return);
					} catch (t) {
						W(a, a.return, t);
					}
				}
				break;
			case 1:
				ck(b, a);
				ek(a);
				d & 512 && null !== c && Lj(c, c.return);
				break;
			case 5:
				ck(b, a);
				ek(a);
				d & 512 && null !== c && Lj(c, c.return);
				if (a.flags & 32) {
					var e = a.stateNode;
					try {
						ob(e, "");
					} catch (t) {
						W(a, a.return, t);
					}
				}
				if (d & 4 && (e = a.stateNode, null != e)) {
					var f = a.memoizedProps, g = null !== c ? c.memoizedProps : f, h = a.type, k = a.updateQueue;
					a.updateQueue = null;
					if (null !== k) try {
						"input" === h && "radio" === f.type && null != f.name && ab(e, f);
						vb(h, g);
						var l = vb(h, f);
						for (g = 0; g < k.length; g += 2) {
							var m = k[g], q = k[g + 1];
							"style" === m ? sb(e, q) : "dangerouslySetInnerHTML" === m ? nb(e, q) : "children" === m ? ob(e, q) : ta(e, m, q, l);
						}
						switch (h) {
							case "input":
								bb(e, f);
								break;
							case "textarea":
								ib(e, f);
								break;
							case "select":
								var r = e._wrapperState.wasMultiple;
								e._wrapperState.wasMultiple = !!f.multiple;
								var y = f.value;
								null != y ? fb(e, !!f.multiple, y, !1) : r !== !!f.multiple && (null != f.defaultValue ? fb(e, !!f.multiple, f.defaultValue, !0) : fb(e, !!f.multiple, f.multiple ? [] : "", !1));
						}
						e[Pf] = f;
					} catch (t) {
						W(a, a.return, t);
					}
				}
				break;
			case 6:
				ck(b, a);
				ek(a);
				if (d & 4) {
					if (null === a.stateNode) throw Error(p(162));
					e = a.stateNode;
					f = a.memoizedProps;
					try {
						e.nodeValue = f;
					} catch (t) {
						W(a, a.return, t);
					}
				}
				break;
			case 3:
				ck(b, a);
				ek(a);
				if (d & 4 && null !== c && c.memoizedState.isDehydrated) try {
					bd(b.containerInfo);
				} catch (t) {
					W(a, a.return, t);
				}
				break;
			case 4:
				ck(b, a);
				ek(a);
				break;
			case 13:
				ck(b, a);
				ek(a);
				e = a.child;
				e.flags & 8192 && (f = null !== e.memoizedState, e.stateNode.isHidden = f, !f || null !== e.alternate && null !== e.alternate.memoizedState || (fk = B()));
				d & 4 && ak(a);
				break;
			case 22:
				m = null !== c && null !== c.memoizedState;
				a.mode & 1 ? (U = (l = U) || m, ck(b, a), U = l) : ck(b, a);
				ek(a);
				if (d & 8192) {
					l = null !== a.memoizedState;
					if ((a.stateNode.isHidden = l) && !m && 0 !== (a.mode & 1)) for (V = a, m = a.child; null !== m;) {
						for (q = V = m; null !== V;) {
							r = V;
							y = r.child;
							switch (r.tag) {
								case 0:
								case 11:
								case 14:
								case 15:
									Pj(4, r, r.return);
									break;
								case 1:
									Lj(r, r.return);
									var n = r.stateNode;
									if ("function" === typeof n.componentWillUnmount) {
										d = r;
										c = r.return;
										try {
											b = d, n.props = b.memoizedProps, n.state = b.memoizedState, n.componentWillUnmount();
										} catch (t) {
											W(d, c, t);
										}
									}
									break;
								case 5:
									Lj(r, r.return);
									break;
								case 22: if (null !== r.memoizedState) {
									gk(q);
									continue;
								}
							}
							null !== y ? (y.return = r, V = y) : gk(q);
						}
						m = m.sibling;
					}
					a: for (m = null, q = a;;) {
						if (5 === q.tag) {
							if (null === m) {
								m = q;
								try {
									e = q.stateNode, l ? (f = e.style, "function" === typeof f.setProperty ? f.setProperty("display", "none", "important") : f.display = "none") : (h = q.stateNode, k = q.memoizedProps.style, g = void 0 !== k && null !== k && k.hasOwnProperty("display") ? k.display : null, h.style.display = rb("display", g));
								} catch (t) {
									W(a, a.return, t);
								}
							}
						} else if (6 === q.tag) {
							if (null === m) try {
								q.stateNode.nodeValue = l ? "" : q.memoizedProps;
							} catch (t) {
								W(a, a.return, t);
							}
						} else if ((22 !== q.tag && 23 !== q.tag || null === q.memoizedState || q === a) && null !== q.child) {
							q.child.return = q;
							q = q.child;
							continue;
						}
						if (q === a) break a;
						for (; null === q.sibling;) {
							if (null === q.return || q.return === a) break a;
							m === q && (m = null);
							q = q.return;
						}
						m === q && (m = null);
						q.sibling.return = q.return;
						q = q.sibling;
					}
				}
				break;
			case 19:
				ck(b, a);
				ek(a);
				d & 4 && ak(a);
				break;
			case 21: break;
			default: ck(b, a), ek(a);
		}
	}
	function ek(a) {
		var b = a.flags;
		if (b & 2) {
			try {
				a: {
					for (var c = a.return; null !== c;) {
						if (Tj(c)) {
							var d = c;
							break a;
						}
						c = c.return;
					}
					throw Error(p(160));
				}
				switch (d.tag) {
					case 5:
						var e = d.stateNode;
						d.flags & 32 && (ob(e, ""), d.flags &= -33);
						Wj(a, Uj(a), e);
						break;
					case 3:
					case 4:
						var g = d.stateNode.containerInfo;
						Vj(a, Uj(a), g);
						break;
					default: throw Error(p(161));
				}
			} catch (k) {
				W(a, a.return, k);
			}
			a.flags &= -3;
		}
		b & 4096 && (a.flags &= -4097);
	}
	function hk(a, b, c) {
		V = a;
		ik(a, b, c);
	}
	function ik(a, b, c) {
		for (var d = 0 !== (a.mode & 1); null !== V;) {
			var e = V, f = e.child;
			if (22 === e.tag && d) {
				var g = null !== e.memoizedState || Jj;
				if (!g) {
					var h = e.alternate, k = null !== h && null !== h.memoizedState || U;
					h = Jj;
					var l = U;
					Jj = g;
					if ((U = k) && !l) for (V = e; null !== V;) g = V, k = g.child, 22 === g.tag && null !== g.memoizedState ? jk(e) : null !== k ? (k.return = g, V = k) : jk(e);
					for (; null !== f;) V = f, ik(f, b, c), f = f.sibling;
					V = e;
					Jj = h;
					U = l;
				}
				kk(a, b, c);
			} else 0 !== (e.subtreeFlags & 8772) && null !== f ? (f.return = e, V = f) : kk(a, b, c);
		}
	}
	function kk(a) {
		for (; null !== V;) {
			var b = V;
			if (0 !== (b.flags & 8772)) {
				var c = b.alternate;
				try {
					if (0 !== (b.flags & 8772)) switch (b.tag) {
						case 0:
						case 11:
						case 15:
							U || Qj(5, b);
							break;
						case 1:
							var d = b.stateNode;
							if (b.flags & 4 && !U) if (null === c) d.componentDidMount();
							else {
								var e = b.elementType === b.type ? c.memoizedProps : Ci(b.type, c.memoizedProps);
								d.componentDidUpdate(e, c.memoizedState, d.__reactInternalSnapshotBeforeUpdate);
							}
							var f = b.updateQueue;
							null !== f && sh(b, f, d);
							break;
						case 3:
							var g = b.updateQueue;
							if (null !== g) {
								c = null;
								if (null !== b.child) switch (b.child.tag) {
									case 5:
										c = b.child.stateNode;
										break;
									case 1: c = b.child.stateNode;
								}
								sh(b, g, c);
							}
							break;
						case 5:
							var h = b.stateNode;
							if (null === c && b.flags & 4) {
								c = h;
								var k = b.memoizedProps;
								switch (b.type) {
									case "button":
									case "input":
									case "select":
									case "textarea":
										k.autoFocus && c.focus();
										break;
									case "img": k.src && (c.src = k.src);
								}
							}
							break;
						case 6: break;
						case 4: break;
						case 12: break;
						case 13:
							if (null === b.memoizedState) {
								var l = b.alternate;
								if (null !== l) {
									var m = l.memoizedState;
									if (null !== m) {
										var q = m.dehydrated;
										null !== q && bd(q);
									}
								}
							}
							break;
						case 19:
						case 17:
						case 21:
						case 22:
						case 23:
						case 25: break;
						default: throw Error(p(163));
					}
					U || b.flags & 512 && Rj(b);
				} catch (r) {
					W(b, b.return, r);
				}
			}
			if (b === a) {
				V = null;
				break;
			}
			c = b.sibling;
			if (null !== c) {
				c.return = b.return;
				V = c;
				break;
			}
			V = b.return;
		}
	}
	function gk(a) {
		for (; null !== V;) {
			var b = V;
			if (b === a) {
				V = null;
				break;
			}
			var c = b.sibling;
			if (null !== c) {
				c.return = b.return;
				V = c;
				break;
			}
			V = b.return;
		}
	}
	function jk(a) {
		for (; null !== V;) {
			var b = V;
			try {
				switch (b.tag) {
					case 0:
					case 11:
					case 15:
						var c = b.return;
						try {
							Qj(4, b);
						} catch (k) {
							W(b, c, k);
						}
						break;
					case 1:
						var d = b.stateNode;
						if ("function" === typeof d.componentDidMount) {
							var e = b.return;
							try {
								d.componentDidMount();
							} catch (k) {
								W(b, e, k);
							}
						}
						var f = b.return;
						try {
							Rj(b);
						} catch (k) {
							W(b, f, k);
						}
						break;
					case 5:
						var g = b.return;
						try {
							Rj(b);
						} catch (k) {
							W(b, g, k);
						}
				}
			} catch (k) {
				W(b, b.return, k);
			}
			if (b === a) {
				V = null;
				break;
			}
			var h = b.sibling;
			if (null !== h) {
				h.return = b.return;
				V = h;
				break;
			}
			V = b.return;
		}
	}
	var lk = Math.ceil;
	var mk = ua.ReactCurrentDispatcher;
	var nk = ua.ReactCurrentOwner;
	var ok = ua.ReactCurrentBatchConfig;
	var K = 0;
	var Q = null;
	var Y = null;
	var Z = 0;
	var fj = 0;
	var ej = Uf(0);
	var T = 0;
	var pk = null;
	var rh = 0;
	var qk = 0;
	var rk = 0;
	var sk = null;
	var tk = null;
	var fk = 0;
	var Gj = Infinity;
	var uk = null;
	var Oi = !1;
	var Pi = null;
	var Ri = null;
	var vk = !1;
	var wk = null;
	var xk = 0;
	var yk = 0;
	var zk = null;
	var Ak = -1;
	var Bk = 0;
	function R() {
		return 0 !== (K & 6) ? B() : -1 !== Ak ? Ak : Ak = B();
	}
	function yi(a) {
		if (0 === (a.mode & 1)) return 1;
		if (0 !== (K & 2) && 0 !== Z) return Z & -Z;
		if (null !== Kg.transition) return 0 === Bk && (Bk = yc()), Bk;
		a = C;
		if (0 !== a) return a;
		a = window.event;
		a = void 0 === a ? 16 : jd(a.type);
		return a;
	}
	function gi(a, b, c, d) {
		if (50 < yk) throw yk = 0, zk = null, Error(p(185));
		Ac(a, c, d);
		if (0 === (K & 2) || a !== Q) a === Q && (0 === (K & 2) && (qk |= c), 4 === T && Ck(a, Z)), Dk(a, d), 1 === c && 0 === K && 0 === (b.mode & 1) && (Gj = B() + 500, fg && jg());
	}
	function Dk(a, b) {
		var c = a.callbackNode;
		wc(a, b);
		var d = uc(a, a === Q ? Z : 0);
		if (0 === d) null !== c && bc(c), a.callbackNode = null, a.callbackPriority = 0;
		else if (b = d & -d, a.callbackPriority !== b) {
			null != c && bc(c);
			if (1 === b) 0 === a.tag ? ig(Ek.bind(null, a)) : hg(Ek.bind(null, a)), Jf(function() {
				0 === (K & 6) && jg();
			}), c = null;
			else {
				switch (Dc(d)) {
					case 1:
						c = fc;
						break;
					case 4:
						c = gc;
						break;
					case 16:
						c = hc;
						break;
					case 536870912:
						c = jc;
						break;
					default: c = hc;
				}
				c = Fk(c, Gk.bind(null, a));
			}
			a.callbackPriority = b;
			a.callbackNode = c;
		}
	}
	function Gk(a, b) {
		Ak = -1;
		Bk = 0;
		if (0 !== (K & 6)) throw Error(p(327));
		var c = a.callbackNode;
		if (Hk() && a.callbackNode !== c) return null;
		var d = uc(a, a === Q ? Z : 0);
		if (0 === d) return null;
		if (0 !== (d & 30) || 0 !== (d & a.expiredLanes) || b) b = Ik(a, d);
		else {
			b = d;
			var e = K;
			K |= 2;
			var f = Jk();
			if (Q !== a || Z !== b) uk = null, Gj = B() + 500, Kk(a, b);
			do
				try {
					Lk();
					break;
				} catch (h) {
					Mk(a, h);
				}
			while (1);
			$g();
			mk.current = f;
			K = e;
			null !== Y ? b = 0 : (Q = null, Z = 0, b = T);
		}
		if (0 !== b) {
			2 === b && (e = xc(a), 0 !== e && (d = e, b = Nk(a, e)));
			if (1 === b) throw c = pk, Kk(a, 0), Ck(a, d), Dk(a, B()), c;
			if (6 === b) Ck(a, d);
			else {
				e = a.current.alternate;
				if (0 === (d & 30) && !Ok(e) && (b = Ik(a, d), 2 === b && (f = xc(a), 0 !== f && (d = f, b = Nk(a, f))), 1 === b)) throw c = pk, Kk(a, 0), Ck(a, d), Dk(a, B()), c;
				a.finishedWork = e;
				a.finishedLanes = d;
				switch (b) {
					case 0:
					case 1: throw Error(p(345));
					case 2:
						Pk(a, tk, uk);
						break;
					case 3:
						Ck(a, d);
						if ((d & 130023424) === d && (b = fk + 500 - B(), 10 < b)) {
							if (0 !== uc(a, 0)) break;
							e = a.suspendedLanes;
							if ((e & d) !== d) {
								R();
								a.pingedLanes |= a.suspendedLanes & e;
								break;
							}
							a.timeoutHandle = Ff(Pk.bind(null, a, tk, uk), b);
							break;
						}
						Pk(a, tk, uk);
						break;
					case 4:
						Ck(a, d);
						if ((d & 4194240) === d) break;
						b = a.eventTimes;
						for (e = -1; 0 < d;) {
							var g = 31 - oc(d);
							f = 1 << g;
							g = b[g];
							g > e && (e = g);
							d &= ~f;
						}
						d = e;
						d = B() - d;
						d = (120 > d ? 120 : 480 > d ? 480 : 1080 > d ? 1080 : 1920 > d ? 1920 : 3e3 > d ? 3e3 : 4320 > d ? 4320 : 1960 * lk(d / 1960)) - d;
						if (10 < d) {
							a.timeoutHandle = Ff(Pk.bind(null, a, tk, uk), d);
							break;
						}
						Pk(a, tk, uk);
						break;
					case 5:
						Pk(a, tk, uk);
						break;
					default: throw Error(p(329));
				}
			}
		}
		Dk(a, B());
		return a.callbackNode === c ? Gk.bind(null, a) : null;
	}
	function Nk(a, b) {
		var c = sk;
		a.current.memoizedState.isDehydrated && (Kk(a, b).flags |= 256);
		a = Ik(a, b);
		2 !== a && (b = tk, tk = c, null !== b && Fj(b));
		return a;
	}
	function Fj(a) {
		null === tk ? tk = a : tk.push.apply(tk, a);
	}
	function Ok(a) {
		for (var b = a;;) {
			if (b.flags & 16384) {
				var c = b.updateQueue;
				if (null !== c && (c = c.stores, null !== c)) for (var d = 0; d < c.length; d++) {
					var e = c[d], f = e.getSnapshot;
					e = e.value;
					try {
						if (!He(f(), e)) return !1;
					} catch (g) {
						return !1;
					}
				}
			}
			c = b.child;
			if (b.subtreeFlags & 16384 && null !== c) c.return = b, b = c;
			else {
				if (b === a) break;
				for (; null === b.sibling;) {
					if (null === b.return || b.return === a) return !0;
					b = b.return;
				}
				b.sibling.return = b.return;
				b = b.sibling;
			}
		}
		return !0;
	}
	function Ck(a, b) {
		b &= ~rk;
		b &= ~qk;
		a.suspendedLanes |= b;
		a.pingedLanes &= ~b;
		for (a = a.expirationTimes; 0 < b;) {
			var c = 31 - oc(b), d = 1 << c;
			a[c] = -1;
			b &= ~d;
		}
	}
	function Ek(a) {
		if (0 !== (K & 6)) throw Error(p(327));
		Hk();
		var b = uc(a, 0);
		if (0 === (b & 1)) return Dk(a, B()), null;
		var c = Ik(a, b);
		if (0 !== a.tag && 2 === c) {
			var d = xc(a);
			0 !== d && (b = d, c = Nk(a, d));
		}
		if (1 === c) throw c = pk, Kk(a, 0), Ck(a, b), Dk(a, B()), c;
		if (6 === c) throw Error(p(345));
		a.finishedWork = a.current.alternate;
		a.finishedLanes = b;
		Pk(a, tk, uk);
		Dk(a, B());
		return null;
	}
	function Qk(a, b) {
		var c = K;
		K |= 1;
		try {
			return a(b);
		} finally {
			K = c, 0 === K && (Gj = B() + 500, fg && jg());
		}
	}
	function Rk(a) {
		null !== wk && 0 === wk.tag && 0 === (K & 6) && Hk();
		var b = K;
		K |= 1;
		var c = ok.transition, d = C;
		try {
			if (ok.transition = null, C = 1, a) return a();
		} finally {
			C = d, ok.transition = c, K = b, 0 === (K & 6) && jg();
		}
	}
	function Hj() {
		fj = ej.current;
		E(ej);
	}
	function Kk(a, b) {
		a.finishedWork = null;
		a.finishedLanes = 0;
		var c = a.timeoutHandle;
		-1 !== c && (a.timeoutHandle = -1, Gf(c));
		if (null !== Y) for (c = Y.return; null !== c;) {
			var d = c;
			wg(d);
			switch (d.tag) {
				case 1:
					d = d.type.childContextTypes;
					null !== d && void 0 !== d && $f();
					break;
				case 3:
					zh();
					E(Wf);
					E(H);
					Eh();
					break;
				case 5:
					Bh(d);
					break;
				case 4:
					zh();
					break;
				case 13:
					E(L);
					break;
				case 19:
					E(L);
					break;
				case 10:
					ah(d.type._context);
					break;
				case 22:
				case 23: Hj();
			}
			c = c.return;
		}
		Q = a;
		Y = a = Pg(a.current, null);
		Z = fj = b;
		T = 0;
		pk = null;
		rk = qk = rh = 0;
		tk = sk = null;
		if (null !== fh) {
			for (b = 0; b < fh.length; b++) if (c = fh[b], d = c.interleaved, null !== d) {
				c.interleaved = null;
				var e = d.next, f = c.pending;
				if (null !== f) {
					var g = f.next;
					f.next = e;
					d.next = g;
				}
				c.pending = d;
			}
			fh = null;
		}
		return a;
	}
	function Mk(a, b) {
		do {
			var c = Y;
			try {
				$g();
				Fh.current = Rh;
				if (Ih) {
					for (var d = M.memoizedState; null !== d;) {
						var e = d.queue;
						null !== e && (e.pending = null);
						d = d.next;
					}
					Ih = !1;
				}
				Hh = 0;
				O = N = M = null;
				Jh = !1;
				Kh = 0;
				nk.current = null;
				if (null === c || null === c.return) {
					T = 1;
					pk = b;
					Y = null;
					break;
				}
				a: {
					var f = a, g = c.return, h = c, k = b;
					b = Z;
					h.flags |= 32768;
					if (null !== k && "object" === typeof k && "function" === typeof k.then) {
						var l = k, m = h, q = m.tag;
						if (0 === (m.mode & 1) && (0 === q || 11 === q || 15 === q)) {
							var r = m.alternate;
							r ? (m.updateQueue = r.updateQueue, m.memoizedState = r.memoizedState, m.lanes = r.lanes) : (m.updateQueue = null, m.memoizedState = null);
						}
						var y = Ui(g);
						if (null !== y) {
							y.flags &= -257;
							Vi(y, g, h, f, b);
							y.mode & 1 && Si(f, l, b);
							b = y;
							k = l;
							var n = b.updateQueue;
							if (null === n) {
								var t = /* @__PURE__ */ new Set();
								t.add(k);
								b.updateQueue = t;
							} else n.add(k);
							break a;
						} else {
							if (0 === (b & 1)) {
								Si(f, l, b);
								tj();
								break a;
							}
							k = Error(p(426));
						}
					} else if (I && h.mode & 1) {
						var J = Ui(g);
						if (null !== J) {
							0 === (J.flags & 65536) && (J.flags |= 256);
							Vi(J, g, h, f, b);
							Jg(Ji(k, h));
							break a;
						}
					}
					f = k = Ji(k, h);
					4 !== T && (T = 2);
					null === sk ? sk = [f] : sk.push(f);
					f = g;
					do {
						switch (f.tag) {
							case 3:
								f.flags |= 65536;
								b &= -b;
								f.lanes |= b;
								var x = Ni(f, k, b);
								ph(f, x);
								break a;
							case 1:
								h = k;
								var w = f.type, u = f.stateNode;
								if (0 === (f.flags & 128) && ("function" === typeof w.getDerivedStateFromError || null !== u && "function" === typeof u.componentDidCatch && (null === Ri || !Ri.has(u)))) {
									f.flags |= 65536;
									b &= -b;
									f.lanes |= b;
									var F = Qi(f, h, b);
									ph(f, F);
									break a;
								}
						}
						f = f.return;
					} while (null !== f);
				}
				Sk(c);
			} catch (na) {
				b = na;
				Y === c && null !== c && (Y = c = c.return);
				continue;
			}
			break;
		} while (1);
	}
	function Jk() {
		var a = mk.current;
		mk.current = Rh;
		return null === a ? Rh : a;
	}
	function tj() {
		if (0 === T || 3 === T || 2 === T) T = 4;
		null === Q || 0 === (rh & 268435455) && 0 === (qk & 268435455) || Ck(Q, Z);
	}
	function Ik(a, b) {
		var c = K;
		K |= 2;
		var d = Jk();
		if (Q !== a || Z !== b) uk = null, Kk(a, b);
		do
			try {
				Tk();
				break;
			} catch (e) {
				Mk(a, e);
			}
		while (1);
		$g();
		K = c;
		mk.current = d;
		if (null !== Y) throw Error(p(261));
		Q = null;
		Z = 0;
		return T;
	}
	function Tk() {
		for (; null !== Y;) Uk(Y);
	}
	function Lk() {
		for (; null !== Y && !cc();) Uk(Y);
	}
	function Uk(a) {
		var b = Vk(a.alternate, a, fj);
		a.memoizedProps = a.pendingProps;
		null === b ? Sk(a) : Y = b;
		nk.current = null;
	}
	function Sk(a) {
		var b = a;
		do {
			var c = b.alternate;
			a = b.return;
			if (0 === (b.flags & 32768)) {
				if (c = Ej(c, b, fj), null !== c) {
					Y = c;
					return;
				}
			} else {
				c = Ij(c, b);
				if (null !== c) {
					c.flags &= 32767;
					Y = c;
					return;
				}
				if (null !== a) a.flags |= 32768, a.subtreeFlags = 0, a.deletions = null;
				else {
					T = 6;
					Y = null;
					return;
				}
			}
			b = b.sibling;
			if (null !== b) {
				Y = b;
				return;
			}
			Y = b = a;
		} while (null !== b);
		0 === T && (T = 5);
	}
	function Pk(a, b, c) {
		var d = C, e = ok.transition;
		try {
			ok.transition = null, C = 1, Wk(a, b, c, d);
		} finally {
			ok.transition = e, C = d;
		}
		return null;
	}
	function Wk(a, b, c, d) {
		do
			Hk();
		while (null !== wk);
		if (0 !== (K & 6)) throw Error(p(327));
		c = a.finishedWork;
		var e = a.finishedLanes;
		if (null === c) return null;
		a.finishedWork = null;
		a.finishedLanes = 0;
		if (c === a.current) throw Error(p(177));
		a.callbackNode = null;
		a.callbackPriority = 0;
		var f = c.lanes | c.childLanes;
		Bc(a, f);
		a === Q && (Y = Q = null, Z = 0);
		0 === (c.subtreeFlags & 2064) && 0 === (c.flags & 2064) || vk || (vk = !0, Fk(hc, function() {
			Hk();
			return null;
		}));
		f = 0 !== (c.flags & 15990);
		if (0 !== (c.subtreeFlags & 15990) || f) {
			f = ok.transition;
			ok.transition = null;
			var g = C;
			C = 1;
			var h = K;
			K |= 4;
			nk.current = null;
			Oj(a, c);
			dk(c, a);
			Oe(Df);
			dd = !!Cf;
			Df = Cf = null;
			a.current = c;
			hk(c, a, e);
			dc();
			K = h;
			C = g;
			ok.transition = f;
		} else a.current = c;
		vk && (vk = !1, wk = a, xk = e);
		f = a.pendingLanes;
		0 === f && (Ri = null);
		mc(c.stateNode, d);
		Dk(a, B());
		if (null !== b) for (d = a.onRecoverableError, c = 0; c < b.length; c++) e = b[c], d(e.value, {
			componentStack: e.stack,
			digest: e.digest
		});
		if (Oi) throw Oi = !1, a = Pi, Pi = null, a;
		0 !== (xk & 1) && 0 !== a.tag && Hk();
		f = a.pendingLanes;
		0 !== (f & 1) ? a === zk ? yk++ : (yk = 0, zk = a) : yk = 0;
		jg();
		return null;
	}
	function Hk() {
		if (null !== wk) {
			var a = Dc(xk), b = ok.transition, c = C;
			try {
				ok.transition = null;
				C = 16 > a ? 16 : a;
				if (null === wk) var d = !1;
				else {
					a = wk;
					wk = null;
					xk = 0;
					if (0 !== (K & 6)) throw Error(p(331));
					var e = K;
					K |= 4;
					for (V = a.current; null !== V;) {
						var f = V, g = f.child;
						if (0 !== (V.flags & 16)) {
							var h = f.deletions;
							if (null !== h) {
								for (var k = 0; k < h.length; k++) {
									var l = h[k];
									for (V = l; null !== V;) {
										var m = V;
										switch (m.tag) {
											case 0:
											case 11:
											case 15: Pj(8, m, f);
										}
										var q = m.child;
										if (null !== q) q.return = m, V = q;
										else for (; null !== V;) {
											m = V;
											var r = m.sibling, y = m.return;
											Sj(m);
											if (m === l) {
												V = null;
												break;
											}
											if (null !== r) {
												r.return = y;
												V = r;
												break;
											}
											V = y;
										}
									}
								}
								var n = f.alternate;
								if (null !== n) {
									var t = n.child;
									if (null !== t) {
										n.child = null;
										do {
											var J = t.sibling;
											t.sibling = null;
											t = J;
										} while (null !== t);
									}
								}
								V = f;
							}
						}
						if (0 !== (f.subtreeFlags & 2064) && null !== g) g.return = f, V = g;
						else b: for (; null !== V;) {
							f = V;
							if (0 !== (f.flags & 2048)) switch (f.tag) {
								case 0:
								case 11:
								case 15: Pj(9, f, f.return);
							}
							var x = f.sibling;
							if (null !== x) {
								x.return = f.return;
								V = x;
								break b;
							}
							V = f.return;
						}
					}
					var w = a.current;
					for (V = w; null !== V;) {
						g = V;
						var u = g.child;
						if (0 !== (g.subtreeFlags & 2064) && null !== u) u.return = g, V = u;
						else b: for (g = w; null !== V;) {
							h = V;
							if (0 !== (h.flags & 2048)) try {
								switch (h.tag) {
									case 0:
									case 11:
									case 15: Qj(9, h);
								}
							} catch (na) {
								W(h, h.return, na);
							}
							if (h === g) {
								V = null;
								break b;
							}
							var F = h.sibling;
							if (null !== F) {
								F.return = h.return;
								V = F;
								break b;
							}
							V = h.return;
						}
					}
					K = e;
					jg();
					if (lc && "function" === typeof lc.onPostCommitFiberRoot) try {
						lc.onPostCommitFiberRoot(kc, a);
					} catch (na) {}
					d = !0;
				}
				return d;
			} finally {
				C = c, ok.transition = b;
			}
		}
		return !1;
	}
	function Xk(a, b, c) {
		b = Ji(c, b);
		b = Ni(a, b, 1);
		a = nh(a, b, 1);
		b = R();
		null !== a && (Ac(a, 1, b), Dk(a, b));
	}
	function W(a, b, c) {
		if (3 === a.tag) Xk(a, a, c);
		else for (; null !== b;) {
			if (3 === b.tag) {
				Xk(b, a, c);
				break;
			} else if (1 === b.tag) {
				var d = b.stateNode;
				if ("function" === typeof b.type.getDerivedStateFromError || "function" === typeof d.componentDidCatch && (null === Ri || !Ri.has(d))) {
					a = Ji(c, a);
					a = Qi(b, a, 1);
					b = nh(b, a, 1);
					a = R();
					null !== b && (Ac(b, 1, a), Dk(b, a));
					break;
				}
			}
			b = b.return;
		}
	}
	function Ti(a, b, c) {
		var d = a.pingCache;
		null !== d && d.delete(b);
		b = R();
		a.pingedLanes |= a.suspendedLanes & c;
		Q === a && (Z & c) === c && (4 === T || 3 === T && (Z & 130023424) === Z && 500 > B() - fk ? Kk(a, 0) : rk |= c);
		Dk(a, b);
	}
	function Yk(a, b) {
		0 === b && (0 === (a.mode & 1) ? b = 1 : (b = sc, sc <<= 1, 0 === (sc & 130023424) && (sc = 4194304)));
		var c = R();
		a = ih(a, b);
		null !== a && (Ac(a, b, c), Dk(a, c));
	}
	function uj(a) {
		var b = a.memoizedState, c = 0;
		null !== b && (c = b.retryLane);
		Yk(a, c);
	}
	function bk(a, b) {
		var c = 0;
		switch (a.tag) {
			case 13:
				var d = a.stateNode;
				var e = a.memoizedState;
				null !== e && (c = e.retryLane);
				break;
			case 19:
				d = a.stateNode;
				break;
			default: throw Error(p(314));
		}
		null !== d && d.delete(b);
		Yk(a, c);
	}
	var Vk = function(a, b, c) {
		if (null !== a) if (a.memoizedProps !== b.pendingProps || Wf.current) dh = !0;
		else {
			if (0 === (a.lanes & c) && 0 === (b.flags & 128)) return dh = !1, yj(a, b, c);
			dh = 0 !== (a.flags & 131072) ? !0 : !1;
		}
		else dh = !1, I && 0 !== (b.flags & 1048576) && ug(b, ng, b.index);
		b.lanes = 0;
		switch (b.tag) {
			case 2:
				var d = b.type;
				ij(a, b);
				a = b.pendingProps;
				var e = Yf(b, H.current);
				ch(b, c);
				e = Nh(null, b, d, a, e, c);
				var f = Sh();
				b.flags |= 1;
				"object" === typeof e && null !== e && "function" === typeof e.render && void 0 === e.$$typeof ? (b.tag = 1, b.memoizedState = null, b.updateQueue = null, Zf(d) ? (f = !0, cg(b)) : f = !1, b.memoizedState = null !== e.state && void 0 !== e.state ? e.state : null, kh(b), e.updater = Ei, b.stateNode = e, e._reactInternals = b, Ii(b, d, a, c), b = jj(null, b, d, !0, f, c)) : (b.tag = 0, I && f && vg(b), Xi(null, b, e, c), b = b.child);
				return b;
			case 16:
				d = b.elementType;
				a: {
					ij(a, b);
					a = b.pendingProps;
					e = d._init;
					d = e(d._payload);
					b.type = d;
					e = b.tag = Zk(d);
					a = Ci(d, a);
					switch (e) {
						case 0:
							b = cj(null, b, d, a, c);
							break a;
						case 1:
							b = hj(null, b, d, a, c);
							break a;
						case 11:
							b = Yi(null, b, d, a, c);
							break a;
						case 14:
							b = $i(null, b, d, Ci(d.type, a), c);
							break a;
					}
					throw Error(p(306, d, ""));
				}
				return b;
			case 0: return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), cj(a, b, d, e, c);
			case 1: return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), hj(a, b, d, e, c);
			case 3:
				a: {
					kj(b);
					if (null === a) throw Error(p(387));
					d = b.pendingProps;
					f = b.memoizedState;
					e = f.element;
					lh(a, b);
					qh(b, d, null, c);
					var g = b.memoizedState;
					d = g.element;
					if (f.isDehydrated) if (f = {
						element: d,
						isDehydrated: !1,
						cache: g.cache,
						pendingSuspenseBoundaries: g.pendingSuspenseBoundaries,
						transitions: g.transitions
					}, b.updateQueue.baseState = f, b.memoizedState = f, b.flags & 256) {
						e = Ji(Error(p(423)), b);
						b = lj(a, b, d, c, e);
						break a;
					} else if (d !== e) {
						e = Ji(Error(p(424)), b);
						b = lj(a, b, d, c, e);
						break a;
					} else for (yg = Lf(b.stateNode.containerInfo.firstChild), xg = b, I = !0, zg = null, c = Vg(b, null, d, c), b.child = c; c;) c.flags = c.flags & -3 | 4096, c = c.sibling;
					else {
						Ig();
						if (d === e) {
							b = Zi(a, b, c);
							break a;
						}
						Xi(a, b, d, c);
					}
					b = b.child;
				}
				return b;
			case 5: return Ah(b), null === a && Eg(b), d = b.type, e = b.pendingProps, f = null !== a ? a.memoizedProps : null, g = e.children, Ef(d, e) ? g = null : null !== f && Ef(d, f) && (b.flags |= 32), gj(a, b), Xi(a, b, g, c), b.child;
			case 6: return null === a && Eg(b), null;
			case 13: return oj(a, b, c);
			case 4: return yh(b, b.stateNode.containerInfo), d = b.pendingProps, null === a ? b.child = Ug(b, null, d, c) : Xi(a, b, d, c), b.child;
			case 11: return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), Yi(a, b, d, e, c);
			case 7: return Xi(a, b, b.pendingProps, c), b.child;
			case 8: return Xi(a, b, b.pendingProps.children, c), b.child;
			case 12: return Xi(a, b, b.pendingProps.children, c), b.child;
			case 10:
				a: {
					d = b.type._context;
					e = b.pendingProps;
					f = b.memoizedProps;
					g = e.value;
					G(Wg, d._currentValue);
					d._currentValue = g;
					if (null !== f) if (He(f.value, g)) {
						if (f.children === e.children && !Wf.current) {
							b = Zi(a, b, c);
							break a;
						}
					} else for (f = b.child, null !== f && (f.return = b); null !== f;) {
						var h = f.dependencies;
						if (null !== h) {
							g = f.child;
							for (var k = h.firstContext; null !== k;) {
								if (k.context === d) {
									if (1 === f.tag) {
										k = mh(-1, c & -c);
										k.tag = 2;
										var l = f.updateQueue;
										if (null !== l) {
											l = l.shared;
											var m = l.pending;
											null === m ? k.next = k : (k.next = m.next, m.next = k);
											l.pending = k;
										}
									}
									f.lanes |= c;
									k = f.alternate;
									null !== k && (k.lanes |= c);
									bh(f.return, c, b);
									h.lanes |= c;
									break;
								}
								k = k.next;
							}
						} else if (10 === f.tag) g = f.type === b.type ? null : f.child;
						else if (18 === f.tag) {
							g = f.return;
							if (null === g) throw Error(p(341));
							g.lanes |= c;
							h = g.alternate;
							null !== h && (h.lanes |= c);
							bh(g, c, b);
							g = f.sibling;
						} else g = f.child;
						if (null !== g) g.return = f;
						else for (g = f; null !== g;) {
							if (g === b) {
								g = null;
								break;
							}
							f = g.sibling;
							if (null !== f) {
								f.return = g.return;
								g = f;
								break;
							}
							g = g.return;
						}
						f = g;
					}
					Xi(a, b, e.children, c);
					b = b.child;
				}
				return b;
			case 9: return e = b.type, d = b.pendingProps.children, ch(b, c), e = eh(e), d = d(e), b.flags |= 1, Xi(a, b, d, c), b.child;
			case 14: return d = b.type, e = Ci(d, b.pendingProps), e = Ci(d.type, e), $i(a, b, d, e, c);
			case 15: return bj(a, b, b.type, b.pendingProps, c);
			case 17: return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), ij(a, b), b.tag = 1, Zf(d) ? (a = !0, cg(b)) : a = !1, ch(b, c), Gi(b, d, e), Ii(b, d, e, c), jj(null, b, d, !0, a, c);
			case 19: return xj(a, b, c);
			case 22: return dj(a, b, c);
		}
		throw Error(p(156, b.tag));
	};
	function Fk(a, b) {
		return ac(a, b);
	}
	function $k(a, b, c, d) {
		this.tag = a;
		this.key = c;
		this.sibling = this.child = this.return = this.stateNode = this.type = this.elementType = null;
		this.index = 0;
		this.ref = null;
		this.pendingProps = b;
		this.dependencies = this.memoizedState = this.updateQueue = this.memoizedProps = null;
		this.mode = d;
		this.subtreeFlags = this.flags = 0;
		this.deletions = null;
		this.childLanes = this.lanes = 0;
		this.alternate = null;
	}
	function Bg(a, b, c, d) {
		return new $k(a, b, c, d);
	}
	function aj(a) {
		a = a.prototype;
		return !(!a || !a.isReactComponent);
	}
	function Zk(a) {
		if ("function" === typeof a) return aj(a) ? 1 : 0;
		if (void 0 !== a && null !== a) {
			a = a.$$typeof;
			if (a === Da) return 11;
			if (a === Ga) return 14;
		}
		return 2;
	}
	function Pg(a, b) {
		var c = a.alternate;
		null === c ? (c = Bg(a.tag, b, a.key, a.mode), c.elementType = a.elementType, c.type = a.type, c.stateNode = a.stateNode, c.alternate = a, a.alternate = c) : (c.pendingProps = b, c.type = a.type, c.flags = 0, c.subtreeFlags = 0, c.deletions = null);
		c.flags = a.flags & 14680064;
		c.childLanes = a.childLanes;
		c.lanes = a.lanes;
		c.child = a.child;
		c.memoizedProps = a.memoizedProps;
		c.memoizedState = a.memoizedState;
		c.updateQueue = a.updateQueue;
		b = a.dependencies;
		c.dependencies = null === b ? null : {
			lanes: b.lanes,
			firstContext: b.firstContext
		};
		c.sibling = a.sibling;
		c.index = a.index;
		c.ref = a.ref;
		return c;
	}
	function Rg(a, b, c, d, e, f) {
		var g = 2;
		d = a;
		if ("function" === typeof a) aj(a) && (g = 1);
		else if ("string" === typeof a) g = 5;
		else a: switch (a) {
			case ya: return Tg(c.children, e, f, b);
			case za:
				g = 8;
				e |= 8;
				break;
			case Aa: return a = Bg(12, c, b, e | 2), a.elementType = Aa, a.lanes = f, a;
			case Ea: return a = Bg(13, c, b, e), a.elementType = Ea, a.lanes = f, a;
			case Fa: return a = Bg(19, c, b, e), a.elementType = Fa, a.lanes = f, a;
			case Ia: return pj(c, e, f, b);
			default:
				if ("object" === typeof a && null !== a) switch (a.$$typeof) {
					case Ba:
						g = 10;
						break a;
					case Ca:
						g = 9;
						break a;
					case Da:
						g = 11;
						break a;
					case Ga:
						g = 14;
						break a;
					case Ha:
						g = 16;
						d = null;
						break a;
				}
				throw Error(p(130, null == a ? a : typeof a, ""));
		}
		b = Bg(g, c, b, e);
		b.elementType = a;
		b.type = d;
		b.lanes = f;
		return b;
	}
	function Tg(a, b, c, d) {
		a = Bg(7, a, d, b);
		a.lanes = c;
		return a;
	}
	function pj(a, b, c, d) {
		a = Bg(22, a, d, b);
		a.elementType = Ia;
		a.lanes = c;
		a.stateNode = { isHidden: !1 };
		return a;
	}
	function Qg(a, b, c) {
		a = Bg(6, a, null, b);
		a.lanes = c;
		return a;
	}
	function Sg(a, b, c) {
		b = Bg(4, null !== a.children ? a.children : [], a.key, b);
		b.lanes = c;
		b.stateNode = {
			containerInfo: a.containerInfo,
			pendingChildren: null,
			implementation: a.implementation
		};
		return b;
	}
	function al(a, b, c, d, e) {
		this.tag = b;
		this.containerInfo = a;
		this.finishedWork = this.pingCache = this.current = this.pendingChildren = null;
		this.timeoutHandle = -1;
		this.callbackNode = this.pendingContext = this.context = null;
		this.callbackPriority = 0;
		this.eventTimes = zc(0);
		this.expirationTimes = zc(-1);
		this.entangledLanes = this.finishedLanes = this.mutableReadLanes = this.expiredLanes = this.pingedLanes = this.suspendedLanes = this.pendingLanes = 0;
		this.entanglements = zc(0);
		this.identifierPrefix = d;
		this.onRecoverableError = e;
		this.mutableSourceEagerHydrationData = null;
	}
	function bl(a, b, c, d, e, f, g, h, k) {
		a = new al(a, b, c, h, k);
		1 === b ? (b = 1, !0 === f && (b |= 8)) : b = 0;
		f = Bg(3, null, null, b);
		a.current = f;
		f.stateNode = a;
		f.memoizedState = {
			element: d,
			isDehydrated: c,
			cache: null,
			transitions: null,
			pendingSuspenseBoundaries: null
		};
		kh(f);
		return a;
	}
	function cl(a, b, c) {
		var d = 3 < arguments.length && void 0 !== arguments[3] ? arguments[3] : null;
		return {
			$$typeof: wa,
			key: null == d ? null : "" + d,
			children: a,
			containerInfo: b,
			implementation: c
		};
	}
	function dl(a) {
		if (!a) return Vf;
		a = a._reactInternals;
		a: {
			if (Vb(a) !== a || 1 !== a.tag) throw Error(p(170));
			var b = a;
			do {
				switch (b.tag) {
					case 3:
						b = b.stateNode.context;
						break a;
					case 1: if (Zf(b.type)) {
						b = b.stateNode.__reactInternalMemoizedMergedChildContext;
						break a;
					}
				}
				b = b.return;
			} while (null !== b);
			throw Error(p(171));
		}
		if (1 === a.tag) {
			var c = a.type;
			if (Zf(c)) return bg(a, c, b);
		}
		return b;
	}
	function el(a, b, c, d, e, f, g, h, k) {
		a = bl(c, d, !0, a, e, f, g, h, k);
		a.context = dl(null);
		c = a.current;
		d = R();
		e = yi(c);
		f = mh(d, e);
		f.callback = void 0 !== b && null !== b ? b : null;
		nh(c, f, e);
		a.current.lanes = e;
		Ac(a, e, d);
		Dk(a, d);
		return a;
	}
	function fl(a, b, c, d) {
		var e = b.current, f = R(), g = yi(e);
		c = dl(c);
		null === b.context ? b.context = c : b.pendingContext = c;
		b = mh(f, g);
		b.payload = { element: a };
		d = void 0 === d ? null : d;
		null !== d && (b.callback = d);
		a = nh(e, b, g);
		null !== a && (gi(a, e, g, f), oh(a, e, g));
		return g;
	}
	function gl(a) {
		a = a.current;
		if (!a.child) return null;
		switch (a.child.tag) {
			case 5: return a.child.stateNode;
			default: return a.child.stateNode;
		}
	}
	function hl(a, b) {
		a = a.memoizedState;
		if (null !== a && null !== a.dehydrated) {
			var c = a.retryLane;
			a.retryLane = 0 !== c && c < b ? c : b;
		}
	}
	function il(a, b) {
		hl(a, b);
		(a = a.alternate) && hl(a, b);
	}
	function jl() {
		return null;
	}
	var kl = "function" === typeof reportError ? reportError : function(a) {
		console.error(a);
	};
	function ll(a) {
		this._internalRoot = a;
	}
	ml.prototype.render = ll.prototype.render = function(a) {
		var b = this._internalRoot;
		if (null === b) throw Error(p(409));
		fl(a, b, null, null);
	};
	ml.prototype.unmount = ll.prototype.unmount = function() {
		var a = this._internalRoot;
		if (null !== a) {
			this._internalRoot = null;
			var b = a.containerInfo;
			Rk(function() {
				fl(null, a, null, null);
			});
			b[uf] = null;
		}
	};
	function ml(a) {
		this._internalRoot = a;
	}
	ml.prototype.unstable_scheduleHydration = function(a) {
		if (a) {
			var b = Hc();
			a = {
				blockedOn: null,
				target: a,
				priority: b
			};
			for (var c = 0; c < Qc.length && 0 !== b && b < Qc[c].priority; c++);
			Qc.splice(c, 0, a);
			0 === c && Vc(a);
		}
	};
	function nl(a) {
		return !(!a || 1 !== a.nodeType && 9 !== a.nodeType && 11 !== a.nodeType);
	}
	function ol(a) {
		return !(!a || 1 !== a.nodeType && 9 !== a.nodeType && 11 !== a.nodeType && (8 !== a.nodeType || " react-mount-point-unstable " !== a.nodeValue));
	}
	function pl() {}
	function ql(a, b, c, d, e) {
		if (e) {
			if ("function" === typeof d) {
				var f = d;
				d = function() {
					var a = gl(g);
					f.call(a);
				};
			}
			var g = el(b, d, a, 0, null, !1, !1, "", pl);
			a._reactRootContainer = g;
			a[uf] = g.current;
			sf(8 === a.nodeType ? a.parentNode : a);
			Rk();
			return g;
		}
		for (; e = a.lastChild;) a.removeChild(e);
		if ("function" === typeof d) {
			var h = d;
			d = function() {
				var a = gl(k);
				h.call(a);
			};
		}
		var k = bl(a, 0, !1, null, null, !1, !1, "", pl);
		a._reactRootContainer = k;
		a[uf] = k.current;
		sf(8 === a.nodeType ? a.parentNode : a);
		Rk(function() {
			fl(b, k, c, d);
		});
		return k;
	}
	function rl(a, b, c, d, e) {
		var f = c._reactRootContainer;
		if (f) {
			var g = f;
			if ("function" === typeof e) {
				var h = e;
				e = function() {
					var a = gl(g);
					h.call(a);
				};
			}
			fl(b, g, a, e);
		} else g = ql(c, b, a, e, d);
		return gl(g);
	}
	Ec = function(a) {
		switch (a.tag) {
			case 3:
				var b = a.stateNode;
				if (b.current.memoizedState.isDehydrated) {
					var c = tc(b.pendingLanes);
					0 !== c && (Cc(b, c | 1), Dk(b, B()), 0 === (K & 6) && (Gj = B() + 500, jg()));
				}
				break;
			case 13: Rk(function() {
				var b = ih(a, 1);
				if (null !== b) gi(b, a, 1, R());
			}), il(a, 1);
		}
	};
	Fc = function(a) {
		if (13 === a.tag) {
			var b = ih(a, 134217728);
			if (null !== b) gi(b, a, 134217728, R());
			il(a, 134217728);
		}
	};
	Gc = function(a) {
		if (13 === a.tag) {
			var b = yi(a), c = ih(a, b);
			if (null !== c) gi(c, a, b, R());
			il(a, b);
		}
	};
	Hc = function() {
		return C;
	};
	Ic = function(a, b) {
		var c = C;
		try {
			return C = a, b();
		} finally {
			C = c;
		}
	};
	yb = function(a, b, c) {
		switch (b) {
			case "input":
				bb(a, c);
				b = c.name;
				if ("radio" === c.type && null != b) {
					for (c = a; c.parentNode;) c = c.parentNode;
					c = c.querySelectorAll("input[name=" + JSON.stringify("" + b) + "][type=\"radio\"]");
					for (b = 0; b < c.length; b++) {
						var d = c[b];
						if (d !== a && d.form === a.form) {
							var e = Db(d);
							if (!e) throw Error(p(90));
							Wa(d);
							bb(d, e);
						}
					}
				}
				break;
			case "textarea":
				ib(a, c);
				break;
			case "select": b = c.value, null != b && fb(a, !!c.multiple, b, !1);
		}
	};
	Gb = Qk;
	Hb = Rk;
	var sl = {
		usingClientEntryPoint: !1,
		Events: [
			Cb,
			ue,
			Db,
			Eb,
			Fb,
			Qk
		]
	};
	var tl = {
		findFiberByHostInstance: Wc,
		bundleType: 0,
		version: "18.3.1",
		rendererPackageName: "react-dom"
	};
	var ul = {
		bundleType: tl.bundleType,
		version: tl.version,
		rendererPackageName: tl.rendererPackageName,
		rendererConfig: tl.rendererConfig,
		overrideHookState: null,
		overrideHookStateDeletePath: null,
		overrideHookStateRenamePath: null,
		overrideProps: null,
		overridePropsDeletePath: null,
		overridePropsRenamePath: null,
		setErrorHandler: null,
		setSuspenseHandler: null,
		scheduleUpdate: null,
		currentDispatcherRef: ua.ReactCurrentDispatcher,
		findHostInstanceByFiber: function(a) {
			a = Zb(a);
			return null === a ? null : a.stateNode;
		},
		findFiberByHostInstance: tl.findFiberByHostInstance || jl,
		findHostInstancesForRefresh: null,
		scheduleRefresh: null,
		scheduleRoot: null,
		setRefreshHandler: null,
		getCurrentFiber: null,
		reconcilerVersion: "18.3.1-next-f1338f8080-20240426"
	};
	if ("undefined" !== typeof __REACT_DEVTOOLS_GLOBAL_HOOK__) {
		var vl = __REACT_DEVTOOLS_GLOBAL_HOOK__;
		if (!vl.isDisabled && vl.supportsFiber) try {
			kc = vl.inject(ul), lc = vl;
		} catch (a) {}
	}
	exports.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED = sl;
	exports.createPortal = function(a, b) {
		var c = 2 < arguments.length && void 0 !== arguments[2] ? arguments[2] : null;
		if (!nl(b)) throw Error(p(200));
		return cl(a, b, null, c);
	};
	exports.createRoot = function(a, b) {
		if (!nl(a)) throw Error(p(299));
		var c = !1, d = "", e = kl;
		null !== b && void 0 !== b && (!0 === b.unstable_strictMode && (c = !0), void 0 !== b.identifierPrefix && (d = b.identifierPrefix), void 0 !== b.onRecoverableError && (e = b.onRecoverableError));
		b = bl(a, 1, !1, null, null, c, !1, d, e);
		a[uf] = b.current;
		sf(8 === a.nodeType ? a.parentNode : a);
		return new ll(b);
	};
	exports.findDOMNode = function(a) {
		if (null == a) return null;
		if (1 === a.nodeType) return a;
		var b = a._reactInternals;
		if (void 0 === b) {
			if ("function" === typeof a.render) throw Error(p(188));
			a = Object.keys(a).join(",");
			throw Error(p(268, a));
		}
		a = Zb(b);
		a = null === a ? null : a.stateNode;
		return a;
	};
	exports.flushSync = function(a) {
		return Rk(a);
	};
	exports.hydrate = function(a, b, c) {
		if (!ol(b)) throw Error(p(200));
		return rl(null, a, b, !0, c);
	};
	exports.hydrateRoot = function(a, b, c) {
		if (!nl(a)) throw Error(p(405));
		var d = null != c && c.hydratedSources || null, e = !1, f = "", g = kl;
		null !== c && void 0 !== c && (!0 === c.unstable_strictMode && (e = !0), void 0 !== c.identifierPrefix && (f = c.identifierPrefix), void 0 !== c.onRecoverableError && (g = c.onRecoverableError));
		b = el(b, null, a, 1, null != c ? c : null, e, !1, f, g);
		a[uf] = b.current;
		sf(a);
		if (d) for (a = 0; a < d.length; a++) c = d[a], e = c._getVersion, e = e(c._source), null == b.mutableSourceEagerHydrationData ? b.mutableSourceEagerHydrationData = [c, e] : b.mutableSourceEagerHydrationData.push(c, e);
		return new ml(b);
	};
	exports.render = function(a, b, c) {
		if (!ol(b)) throw Error(p(200));
		return rl(null, a, b, !1, c);
	};
	exports.unmountComponentAtNode = function(a) {
		if (!ol(a)) throw Error(p(40));
		return a._reactRootContainer ? (Rk(function() {
			rl(null, null, a, !1, function() {
				a._reactRootContainer = null;
				a[uf] = null;
			});
		}), !0) : !1;
	};
	exports.unstable_batchedUpdates = Qk;
	exports.unstable_renderSubtreeIntoContainer = function(a, b, c, d) {
		if (!ol(c)) throw Error(p(200));
		if (null == a || void 0 === a._reactInternals) throw Error(p(38));
		return rl(a, b, c, !1, d);
	};
	exports.version = "18.3.1-next-f1338f8080-20240426";
}));
//#endregion
//#region trove/apps/web/node_modules/react-dom/index.js
var require_react_dom = /* @__PURE__ */ __commonJSMin(((exports, module) => {
	function checkDCE() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ === "undefined" || typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE !== "function") return;
		try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(checkDCE);
		} catch (err) {
			console.error(err);
		}
	}
	checkDCE();
	module.exports = require_react_dom_production_min();
}));
//#endregion
//#region trove/apps/web/node_modules/react-dom/client.js
var require_client = /* @__PURE__ */ __commonJSMin(((exports) => {
	var m = require_react_dom();
	exports.createRoot = m.createRoot;
	exports.hydrateRoot = m.hydrateRoot;
}));
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/components/src/store.ts
var import_react_dom = require_react_dom();
var import_client = require_client();
var import_react = /* @__PURE__ */ __toESM(require_react(), 1);
/**
* Subscribe a React component to an immutable Rust/host snapshot stream via
* `useSyncExternalStore`, guaranteeing clean unsubscribe on unmount and zero
* stale closures when `adapter` changes.
*/
function useSnapshotStore(adapter) {
	const subscribe = (0, import_react.useCallback)((onStoreChange) => adapter.subscribe(onStoreChange), [adapter]);
	const getSnapshot = (0, import_react.useCallback)(() => adapter.getSnapshot(), [adapter]);
	const getServerSnapshot = (0, import_react.useCallback)(() => adapter.getServerSnapshot ? adapter.getServerSnapshot() : adapter.getSnapshot(), [adapter]);
	return (0, import_react.useSyncExternalStore)(subscribe, getSnapshot, getServerSnapshot);
}
function createMemoryStoreAdapter(initial) {
	let current = initial;
	const listeners = /* @__PURE__ */ new Set();
	const emit = () => {
		for (const listener of Array.from(listeners)) listener();
	};
	return {
		getSnapshot: () => current,
		getServerSnapshot: () => current,
		subscribe: (listener) => {
			listeners.add(listener);
			let active = true;
			return () => {
				if (!active) return;
				active = false;
				listeners.delete(listener);
			};
		},
		setSnapshot: (next) => {
			if (Object.is(current, next)) return;
			current = next;
			emit();
		},
		updateSnapshot: (updater) => {
			const next = updater(current);
			if (Object.is(current, next)) return;
			current = next;
			emit();
		},
		listenerCount: () => listeners.size
	};
}
//#endregion
//#region trove/node_modules/.bun/react@18.3.1/node_modules/react/cjs/react-jsx-runtime.production.min.js
/**
* @license React
* react-jsx-runtime.production.min.js
*
* Copyright (c) Facebook, Inc. and its affiliates.
*
* This source code is licensed under the MIT license found in the
* LICENSE file in the root directory of this source tree.
*/
var require_react_jsx_runtime_production_min = /* @__PURE__ */ __commonJSMin(((exports) => {
	var f = require_react();
	var k = Symbol.for("react.element");
	var l = Symbol.for("react.fragment");
	var m = Object.prototype.hasOwnProperty;
	var n = f.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED.ReactCurrentOwner;
	var p = {
		key: !0,
		ref: !0,
		__self: !0,
		__source: !0
	};
	function q(c, a, g) {
		var b, d = {}, e = null, h = null;
		void 0 !== g && (e = "" + g);
		void 0 !== a.key && (e = "" + a.key);
		void 0 !== a.ref && (h = a.ref);
		for (b in a) m.call(a, b) && !p.hasOwnProperty(b) && (d[b] = a[b]);
		if (c && c.defaultProps) for (b in a = c.defaultProps, a) void 0 === d[b] && (d[b] = a[b]);
		return {
			$$typeof: k,
			type: c,
			key: e,
			ref: h,
			props: d,
			_owner: n.current
		};
	}
	exports.Fragment = l;
	exports.jsx = q;
	exports.jsxs = q;
}));
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/components/src/StatusBadge.tsx
var import_jsx_runtime = (/* @__PURE__ */ __commonJSMin(((exports, module) => {
	module.exports = require_react_jsx_runtime_production_min();
})))();
const STATUS_DESCRIPTORS = {
	LocalSaved: {
		label: "Saved locally",
		tone: "neutral"
	},
	PendingSync: {
		label: "Pending sync",
		tone: "warning"
	},
	RemoteConfirmed: {
		label: "Remote confirmed",
		tone: "success"
	},
	Conflict: {
		label: "Sync conflict",
		tone: "error"
	},
	Connecting: {
		label: "Connecting…",
		tone: "accent"
	},
	Connected: {
		label: "Connected",
		tone: "success"
	},
	Reconnecting: {
		label: "Reconnecting…",
		tone: "warning"
	},
	Offline: {
		label: "Offline",
		tone: "warning"
	},
	Disconnected: {
		label: "Disconnected",
		tone: "warning"
	},
	DaemonUnavailable: {
		label: "Daemon unavailable",
		tone: "error"
	},
	Unauthorized: {
		label: "Unauthorized",
		tone: "error"
	},
	Ready: {
		label: "Search ready",
		tone: "success"
	},
	IndexPreparing: {
		label: "Preparing index…",
		tone: "accent"
	},
	IndexCatchingUp: {
		label: "Index catching up…",
		tone: "accent"
	},
	Empty: {
		label: "Empty",
		tone: "neutral"
	},
	Unavailable: {
		label: "Unavailable",
		tone: "neutral"
	},
	Stalled: {
		label: "Stalled",
		tone: "warning"
	},
	Unobserved: {
		label: "Unobserved",
		tone: "neutral"
	}
};
/**
* Map a snake_case Rust `ConnectionPhase` to a `ConnectionSyncStatus`.
*/
function connectionPhaseToStatus(phase) {
	switch (phase) {
		case "connecting": return "Connecting";
		case "connected": return "Connected";
		case "reconnecting": return "Reconnecting";
		case "offline": return "Offline";
		case "daemon_unavailable": return "DaemonUnavailable";
		case "unauthorized": return "Unauthorized";
		default: return "Disconnected";
	}
}
/**
* Map a snake_case Rust `SyncCommitState` tag to a `ConnectionSyncStatus`.
*/
function syncCommitStateToStatus(state) {
	switch (state) {
		case "local_saved": return "LocalSaved";
		case "pending_sync": return "PendingSync";
		case "remote_confirmed": return "RemoteConfirmed";
		case "conflict": return "Conflict";
		default: return "LocalSaved";
	}
}
function StatusBadge({ status, label, detail, tone, className }) {
	const descriptor = STATUS_DESCRIPTORS[status];
	const resolvedTone = tone ?? descriptor.tone;
	const resolvedLabel = label ?? descriptor.label;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
		role: "status",
		className: className ? `trove-badge ${className}` : "trove-badge",
		"data-status": status,
		"data-tone": resolvedTone,
		title: detail ?? resolvedLabel,
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
			className: "trove-badge-dot",
			"aria-hidden": "true"
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: resolvedLabel })]
	});
}
/**
* Gate interactive UI regions behind an explicit host/Rust capability flag,
* surfacing the exact disabled reason whenever unavailable.
*/
function CapabilityGate({ allowed, reason, children, fallback, renderDisabled, className }) {
	if (allowed) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(import_jsx_runtime.Fragment, { children });
	const resolvedReason = reason?.trim() || "Action unavailable in current context";
	if (renderDisabled) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(import_jsx_runtime.Fragment, { children: renderDisabled(resolvedReason) });
	if (fallback !== void 0) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(import_jsx_runtime.Fragment, { children: fallback });
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: className ? `trove-capability-blocked ${className}` : "trove-capability-blocked",
		"data-capability-blocked": "true",
		"data-disabled-reason": resolvedReason,
		"aria-disabled": "true",
		title: resolvedReason,
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
			className: "trove-disabled-reason",
			role: "note",
			children: resolvedReason
		})
	});
}
/**
* Capability-gated button that preserves visible disabled affordance and surfaces
* the exact disabled reason via tooltip, data attribute, and optional inline note.
*/
function CapabilityButton({ allowed, disabled = false, disabledReason, variant = "default", showReasonInline = false, className, title, children, type = "button", onClick, ...rest }) {
	const isDisabled = !allowed || disabled;
	const effectiveReason = !allowed ? disabledReason?.trim() || "Unavailable in current host capability" : disabled ? disabledReason?.trim() || void 0 : void 0;
	const variantClass = variant === "primary" ? "trove-btn trove-btn-primary" : variant === "danger" ? "trove-btn trove-btn-danger" : variant === "quiet" ? "trove-btn trove-btn-quiet" : "trove-btn";
	const resolvedClass = className ? `${variantClass} ${className}` : variantClass;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
		className: "trove-capability-blocked",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
			...rest,
			type,
			className: resolvedClass,
			disabled: isDisabled,
			"aria-disabled": isDisabled || void 0,
			"data-capability-allowed": String(allowed),
			"data-disabled-reason": effectiveReason,
			title: effectiveReason ?? title,
			onClick: isDisabled ? void 0 : onClick,
			children
		}), showReasonInline && isDisabled && effectiveReason && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
			className: "trove-disabled-reason",
			children: effectiveReason
		})]
	});
}
const EMPTY_STATE_COPY = {
	empty: {
		title: "No items match this view",
		description: "Try clearing filters or switching to another source."
	},
	index_preparing: {
		title: "Preparing search index…",
		description: "Search results are not finalized yet while the local index builds.",
		badge: "IndexPreparing"
	},
	index_catching_up: {
		title: "Search index catching up…",
		description: "Recent changes are still being indexed; zero hits are not final yet.",
		badge: "IndexCatchingUp"
	},
	offline: {
		title: "Working offline",
		description: "Remote resources are unreachable; already synced metadata remains browsable.",
		badge: "Offline"
	},
	disconnected: {
		title: "Connection lost",
		description: "Reconnect to resume live queries and updates.",
		badge: "Disconnected"
	},
	permission_denied: {
		title: "Access denied",
		description: "You do not have permission to view this resource in the active workspace.",
		badge: "Unauthorized"
	},
	stale: {
		title: "View snapshot is out of date",
		description: "Refresh to reload from the latest library revision."
	},
	error: {
		title: "Unable to load items",
		description: "An error occurred while reading this view."
	}
};
function EmptyState({ kind, title, description, errorId, action, className }) {
	const defaults = EMPTY_STATE_COPY[kind];
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		role: kind === "error" || kind === "permission_denied" ? "alert" : "status",
		className: className ? `trove-empty-state ${className}` : "trove-empty-state",
		"data-empty-kind": kind,
		children: [
			defaults.badge && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: defaults.badge }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h3", {
				className: "trove-empty-title",
				children: title ?? defaults.title
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "trove-empty-description",
				children: description ?? defaults.description
			}),
			errorId && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
				className: "trove-error-id",
				children: ["Error ID: ", errorId]
			}),
			action && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", { children: action })
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/components/src/RatingControl.tsx
/**
* Pure display projection for `trove:rating100` honoring A06 semantics:
* - `null`/`undefined`: missing attribute ("Unrated")
* - `0`: present historical zero ("Rated 0" — distinct from Unrated!)
* - `20/40/60/80/100`: 1..=5 full stars
* - other `1..=100` (e.g. `79`): displays floor stars (never rounding 79 up to 4 stars)
*   plus the exact raw score.
*/
function describeRating100(rating100) {
	if (rating100 === null || rating100 === void 0) return {
		kind: "unrated",
		filledStars: 0,
		rawRating100: null,
		label: "Unrated"
	};
	if (rating100 === 0) return {
		kind: "historical_zero",
		filledStars: 0,
		rawRating100: 0,
		label: "Rated 0 (historical)"
	};
	const clamped = Math.max(0, Math.min(100, Math.trunc(rating100)));
	if (clamped > 0 && clamped % 20 === 0) {
		const stars = clamped / 20;
		return {
			kind: "stars",
			filledStars: stars,
			rawRating100: clamped,
			label: `${stars} ${stars === 1 ? "star" : "stars"}`
		};
	}
	return {
		kind: "historical_exact",
		filledStars: Math.floor(clamped / 20),
		rawRating100: clamped,
		label: `${clamped}/100 (historical)`
	};
}
const STARS = [
	1,
	2,
	3,
	4,
	5
];
function RatingControl({ rating100, onRate, onClear, locked = false, disabled = false, disabledReason, pending = false, ariaLabel = "Work rating", enableKeyboardShortcuts = true, showClearButton = true, className }) {
	const display = describeRating100(rating100);
	const buttonRefs = (0, import_react.useRef)([]);
	const isDisabled = locked || disabled || pending;
	const effectiveReason = locked ? disabledReason?.trim() || "Rating field is locked" : disabled ? disabledReason?.trim() || "Rating unavailable in current context" : pending ? "Rating update in progress" : void 0;
	const focusControlAt = (0, import_react.useCallback)((index) => {
		const total = showClearButton ? 6 : 5;
		const bounded = (index % total + total) % total;
		buttonRefs.current[bounded]?.focus();
	}, [showClearButton]);
	const handleKeyDown = (0, import_react.useCallback)((event) => {
		if (!enableKeyboardShortcuts) return;
		if (event.metaKey || event.ctrlKey || event.altKey) return;
		if (event.key >= "1" && event.key <= "5") {
			event.preventDefault();
			if (!isDisabled) onRate(Number(event.key));
			return;
		}
		if (event.key === "0" || event.key === "Backspace" || event.key === "Delete") {
			event.preventDefault();
			if (!isDisabled) onClear();
			return;
		}
		const activeIndex = buttonRefs.current.findIndex((btn) => btn !== null && btn === event.target);
		if (event.key === "ArrowRight" || event.key === "ArrowDown") {
			event.preventDefault();
			focusControlAt(activeIndex < 0 ? 0 : activeIndex + 1);
		} else if (event.key === "ArrowLeft" || event.key === "ArrowUp") {
			event.preventDefault();
			focusControlAt(activeIndex < 0 ? 4 : activeIndex - 1);
		} else if (event.key === "Home") {
			event.preventDefault();
			focusControlAt(0);
		} else if (event.key === "End") {
			event.preventDefault();
			focusControlAt(showClearButton ? 5 : 4);
		}
	}, [
		enableKeyboardShortcuts,
		focusControlAt,
		isDisabled,
		onClear,
		onRate,
		showClearButton
	]);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		role: "group",
		"aria-label": ariaLabel,
		"aria-disabled": isDisabled || void 0,
		className: className ? `trove-rating ${className}` : "trove-rating",
		"data-rating-state": display.kind,
		"data-rating100": display.rawRating100 === null ? "" : String(display.rawRating100),
		"data-locked": locked ? "true" : "false",
		"data-disabled-reason": effectiveReason,
		title: effectiveReason,
		onKeyDown: handleKeyDown,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-rating-stars",
				children: STARS.map((star, idx) => {
					const filled = star <= display.filledStars;
					const exactStarSelected = display.kind === "stars" && display.filledStars === star;
					return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						ref: (node) => {
							buttonRefs.current[idx] = node;
						},
						type: "button",
						className: "trove-rating-star",
						"aria-label": `Rate ${star} ${star === 1 ? "star" : "stars"}`,
						"aria-pressed": exactStarSelected,
						"data-star": star,
						"data-filled": filled ? "true" : "false",
						disabled: isDisabled,
						title: effectiveReason ?? `Rate ${star} ${star === 1 ? "star" : "stars"} (key ${star})`,
						onClick: () => {
							if (!isDisabled) onRate(star);
						},
						children: filled ? "★" : "☆"
					}, star);
				})
			}),
			showClearButton && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				ref: (node) => {
					buttonRefs.current[5] = node;
				},
				type: "button",
				className: "trove-btn trove-rating-clear",
				"aria-label": "Clear rating (0)",
				"aria-pressed": display.kind === "unrated",
				"data-rating-clear": "true",
				disabled: isDisabled,
				title: effectiveReason ?? "Clear rating (key 0)",
				onClick: () => {
					if (!isDisabled) onClear();
				},
				children: "Clear"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
				className: "trove-rating-meta",
				"data-testid": "rating-label",
				children: display.label
			}),
			locked && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
				className: "trove-badge",
				"data-tone": "warning",
				"data-testid": "rating-locked-badge",
				children: "Locked"
			}),
			pending && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
				className: "trove-badge",
				"data-tone": "accent",
				"data-testid": "rating-pending-badge",
				children: "Saving…"
			}),
			!locked && disabled && effectiveReason && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
				className: "trove-disabled-reason",
				"data-testid": "rating-disabled-reason",
				children: effectiveReason
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/components/src/ProgressRow.tsx
const ETA_BLOCKING_REASONS = /* @__PURE__ */ new Set([
	"queued",
	"paused",
	"backoff",
	"stalled",
	"reused",
	"disconnected"
]);
const RATE_BLOCKING_REASONS = /* @__PURE__ */ new Set([
	"queued",
	"paused",
	"backoff",
	"reused",
	"disconnected"
]);
const RATE_BLOCKING_ETA_KINDS = /* @__PURE__ */ new Set([
	"queued",
	"paused",
	"backoff",
	"reused",
	"disconnected",
	"done"
]);
const ETA_BLOCKING_ETA_KINDS = /* @__PURE__ */ new Set([
	"queued",
	"paused",
	"backoff",
	"stalled",
	"reused",
	"disconnected",
	"done",
	"unknown"
]);
const TERMINAL_STATES = /* @__PURE__ */ new Set([
	"succeeded",
	"cancelled",
	"failed"
]);
function formatBytes(bytes) {
	if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
	if (bytes < 1024) return `${Math.round(bytes)} B`;
	if (bytes < 1024 ** 2) return `${(bytes / 1024).toFixed(1)} KiB`;
	if (bytes < 1024 ** 3) return `${(bytes / 1024 ** 2).toFixed(1)} MiB`;
	return `${(bytes / 1024 ** 3).toFixed(2)} GiB`;
}
function formatAmount(value, unit) {
	if (!Number.isFinite(value) || value < 0) return "0";
	if (unit === "bytes") return formatBytes(value);
	if (unit === "media_ms") return formatEtaSeconds(Math.round(value / 1e3));
	if (unit === "media_microseconds" || unit === "media_us") return formatEtaSeconds(Math.round(value / 1e6));
	if (unit === "items") return `${Math.round(value)} items`;
	return `${Math.round(value)} ${unit}`;
}
function formatRate(ratePerSec, unit) {
	if (ratePerSec === null || ratePerSec === void 0 || !Number.isFinite(ratePerSec) || ratePerSec < 0) return null;
	if (unit === "bytes") return `${formatBytes(ratePerSec)}/s`;
	if (unit === "items") return `${ratePerSec >= 10 ? Math.round(ratePerSec).toString() : ratePerSec.toFixed(1)} items/s`;
	if (unit === "media_ms") return `${(ratePerSec / 1e3).toFixed(1)}x`;
	if (unit === "media_microseconds" || unit === "media_us") return `${(ratePerSec / 1e6).toFixed(1)}x`;
	return `${ratePerSec.toFixed(1)} ${unit}/s`;
}
function formatEtaSeconds(etaSeconds) {
	if (!Number.isFinite(etaSeconds) || etaSeconds < 0) return "—";
	const rounded = Math.ceil(etaSeconds);
	if (rounded < 60) return `${rounded}s`;
	const minutes = Math.floor(rounded / 60);
	const seconds = rounded % 60;
	if (minutes < 60) return seconds > 0 ? `${minutes}m ${seconds}s` : `${minutes}m`;
	const hours = Math.floor(minutes / 60);
	const remMinutes = minutes % 60;
	return remMinutes > 0 ? `${hours}h ${remMinutes}m` : `${hours}h`;
}
/**
* Pure display formatting of Rust-supplied percent, preserving §09 invariants:
* - Unknown denominator -> `null` (indeterminate display)
* - Estimated denominator -> prefixed with `~`
* - Non-terminal whole job -> never formatted as 100%
*/
function formatDisplayPercent(displayPercent, exactPercent, totalKind, state) {
	if (totalKind === "unknown") return {
		label: null,
		value: null
	};
	const raw = displayPercent ?? (exactPercent !== null && exactPercent !== void 0 ? Math.floor(exactPercent) : null);
	if (raw === null || !Number.isFinite(raw)) return {
		label: null,
		value: null
	};
	const clamped = state !== void 0 && state !== "succeeded" ? Math.max(0, Math.min(99, Math.floor(raw))) : Math.max(0, Math.min(100, Math.floor(raw)));
	return {
		label: `${totalKind === "estimated" ? "~" : ""}${clamped}%`,
		value: clamped
	};
}
function waitingBadgeInfo(reason, isStale, state) {
	if (isStale) return {
		label: "Observation stale",
		tone: "warning"
	};
	if (reason === "disconnected") return {
		label: "Disconnected",
		tone: "warning"
	};
	if (reason === "stalled") return {
		label: "Stalled",
		tone: "warning"
	};
	if (reason === "paused" || state === "paused") return {
		label: "Paused",
		tone: "warning"
	};
	if (reason === "backoff") return {
		label: "Backoff",
		tone: "warning"
	};
	if (reason === "queued") return {
		label: "Queued",
		tone: "neutral"
	};
	if (reason === "reused") return {
		label: "Reused",
		tone: "neutral"
	};
	if (state === "failed") return {
		label: "Failed",
		tone: "error"
	};
	if (state === "cancelled") return {
		label: "Cancelled",
		tone: "neutral"
	};
	if (state === "succeeded") return {
		label: "Succeeded",
		tone: "success"
	};
	if (state === "unobserved") return {
		label: "Unobserved",
		tone: "neutral"
	};
	return null;
}
function resolveEtaDisplay(etaSeconds, etaBasis, waitingReason, isStale, state, etaKind) {
	if (isStale) return null;
	if (state && (TERMINAL_STATES.has(state) || state === "unobserved")) return null;
	if (ETA_BLOCKING_REASONS.has(waitingReason)) return null;
	if (etaKind && ETA_BLOCKING_ETA_KINDS.has(etaKind)) return null;
	if (waitingReason === "estimating" || etaKind === "estimating") return "Estimating…";
	if (etaSeconds === null || etaSeconds === void 0 || !Number.isFinite(etaSeconds)) return null;
	const formatted = formatEtaSeconds(etaSeconds);
	if (etaBasis && etaBasis !== "overall" && etaBasis !== "job" && etaBasis !== "overall_bytes" && etaBasis !== "target_bytes") return `${etaBasis}: ~${formatted}`;
	return `ETA ~${formatted}`;
}
function isTargetRowTerminal(target) {
	if (target.status && TERMINAL_STATES.has(target.status)) return true;
	if (target.failureLabel) return true;
	const phase = target.phase.trim().toLowerCase();
	return phase === "done" || phase === "completed" || phase === "succeeded" || phase === "failed" || phase === "cancelled" || phase === "canceled" || phase === "skipped" || phase === "quarantined" || phase === "unchanged";
}
function TargetRow({ target, parentStale }) {
	const terminal = isTargetRowTerminal(target);
	const unobserved = !terminal && (target.status === "unobserved" || Boolean(target.awaitingDurableReconcile));
	const effectiveStale = !terminal && (parentStale || Boolean(target.isStale));
	const pct = formatDisplayPercent(void 0, target.percent, target.totalKind);
	const rate = !(terminal || unobserved || effectiveStale || RATE_BLOCKING_REASONS.has(target.waitingReason) || Boolean(target.etaKind && RATE_BLOCKING_ETA_KINDS.has(target.etaKind))) ? formatRate(target.ratePerSec, target.unit) : null;
	const eta = resolveEtaDisplay(target.etaSeconds, target.etaBasis, target.waitingReason, effectiveStale, terminal ? target.status ?? "succeeded" : unobserved ? "unobserved" : target.status, target.etaKind);
	const totalText = target.total !== null && target.total !== void 0 ? `${target.totalKind === "estimated" ? "~" : ""}${formatAmount(target.total, target.unit)}` : null;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "trove-progress-target",
		"data-testid": "progress-target-row",
		"data-target-key": target.targetKey,
		"data-target-status": target.status ?? (terminal ? "succeeded" : void 0),
		"data-awaiting-reconcile": target.awaitingDurableReconcile ? "true" : "false",
		"data-waiting-reason": target.waitingReason,
		"data-stale": effectiveStale ? "true" : "false",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-progress-target-head",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: target.name }), target.mediaKind ? ` · ${target.mediaKind}` : ""] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
					className: "trove-badge",
					"data-tone": target.failureLabel ? "error" : terminal && !target.excluded ? "success" : "neutral",
					children: target.phase
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-progress-metrics",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
						formatAmount(target.completed, target.unit),
						totalText ? ` / ${totalText}` : "",
						pct.label ? ` (${pct.label})` : ""
					] }),
					rate && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"data-testid": "target-rate",
						children: rate
					}),
					eta && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"data-testid": "target-eta",
						children: eta
					}),
					effectiveStale && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-badge",
						"data-tone": "warning",
						children: "Stale"
					}),
					!effectiveStale && unobserved && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-badge",
						"data-testid": "target-status-badge",
						"data-tone": "neutral",
						children: "Unobserved"
					}),
					!effectiveStale && !unobserved && target.waitingReason !== "none" && target.waitingReason !== "estimating" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-badge",
						"data-testid": "target-waiting-badge",
						"data-tone": "warning",
						children: target.waitingReason
					}),
					target.bytesRetried !== void 0 && target.bytesRetried > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						"data-testid": "target-retried",
						children: ["Retried ", formatBytes(target.bytesRetried)]
					}),
					target.failureLabel && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-badge",
						"data-tone": "error",
						role: "alert",
						children: target.failureLabel
					})
				]
			}),
			target.stageMeters && target.stageMeters.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-progress-stages",
				"data-testid": "target-stage-meters",
				children: target.stageMeters.map((meter) => {
					const meterRate = !(terminal || unobserved || effectiveStale || RATE_BLOCKING_REASONS.has(meter.waitingReason) || Boolean(meter.etaKind && RATE_BLOCKING_ETA_KINDS.has(meter.etaKind))) ? formatRate(meter.ratePerSec, meter.unit) : null;
					const meterEta = resolveEtaDisplay(meter.etaSeconds, meter.etaBasis, meter.waitingReason, effectiveStale, terminal ? target.status ?? "succeeded" : unobserved ? "unobserved" : target.status, meter.etaKind);
					const meterTotalText = meter.total != null ? `${meter.totalKind === "estimated" ? "~" : ""}${formatAmount(meter.total, meter.unit)}` : null;
					return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						"data-testid": "target-stage-meter",
						"data-stage-phase": meter.phase,
						"data-stage-unit": meter.unit,
						children: [
							meter.phase,
							": ",
							formatAmount(meter.completed, meter.unit),
							meterTotalText ? ` / ${meterTotalText}` : "",
							meterRate ? ` · ${meterRate}` : "",
							meterEta ? ` · ${meterEta}` : "",
							!effectiveStale && meter.waitingReason !== "none" && meter.waitingReason !== "estimating" ? ` · ${meter.waitingReason}` : "",
							meter.bytesRetried !== void 0 && meter.bytesRetried > 0 ? ` · Retried ${formatBytes(meter.bytesRetried)}` : ""
						]
					}, `${meter.phase}-${meter.unit}-${meter.stageInstance ?? 0}`);
				})
			})
		]
	});
}
function formatOriginLabel(origin) {
	if (origin === "capture") return "Capture";
	if (origin === "subscription") return "Subscription";
	if (origin === "source") return "Import";
	return null;
}
function formatShortProvider(providerId) {
	if (!providerId) return null;
	const trimmed = providerId.trim();
	if (!trimmed || trimmed === "unknown") return null;
	return trimmed.startsWith("trove.") ? trimmed.slice(6) : trimmed;
}
function ProgressRow({ snapshot, expanded, defaultExpanded = false, onToggleExpand, onLoadMoreTargets, onPause, onResume, onCancel, onRetry, onViewBatch, compact = false, className }) {
	const [internalExpanded, setInternalExpanded] = (0, import_react.useState)(defaultExpanded);
	const isExpanded = expanded ?? internalExpanded;
	const unit = snapshot.unit ?? "bytes";
	const targets = snapshot.targets ?? [];
	const hasTargetsSection = targets.length > 0 || Boolean(snapshot.hasMoreTargets) || (snapshot.targetsKnown ?? 0) > 0;
	const pct = formatDisplayPercent(snapshot.displayPercent, snapshot.exactPercent, snapshot.totalKind, snapshot.state);
	const badge = waitingBadgeInfo(snapshot.waitingReason, snapshot.isStale, snapshot.state);
	const rateStopped = snapshot.isStale || TERMINAL_STATES.has(snapshot.state) || snapshot.state === "unobserved" || RATE_BLOCKING_REASONS.has(snapshot.waitingReason) || Boolean(snapshot.etaKind && RATE_BLOCKING_ETA_KINDS.has(snapshot.etaKind));
	const primaryRate = !rateStopped ? formatRate(snapshot.ratePerSec, unit) : null;
	const secondaryItemsRate = !rateStopped && unit !== "items" ? formatRate(snapshot.itemsPerSec, "items") : null;
	const etaLabel = resolveEtaDisplay(snapshot.etaSeconds, snapshot.etaBasis, snapshot.waitingReason, snapshot.isStale, snapshot.state, snapshot.etaKind);
	const totalText = snapshot.total !== null && snapshot.total !== void 0 ? `${snapshot.totalKind === "estimated" ? "~" : ""}${formatAmount(snapshot.total, unit)}` : null;
	const toggleExpand = () => {
		const next = !isExpanded;
		if (expanded === void 0) setInternalExpanded(next);
		onToggleExpand?.(next);
	};
	const caps = snapshot.capabilities;
	const isIndeterminate = snapshot.totalKind === "unknown" && !TERMINAL_STATES.has(snapshot.state) && snapshot.state !== "unobserved" && snapshot.state !== "paused" && !snapshot.isStale && snapshot.waitingReason !== "disconnected";
	const targetsRegionId = `trove-targets-${snapshot.id}`;
	const originLabel = formatOriginLabel(snapshot.origin);
	const shortProvider = formatShortProvider(snapshot.providerId);
	const showProviderBadge = shortProvider !== null && !snapshot.name.toLowerCase().startsWith(shortProvider.toLowerCase()) && !(snapshot.providerId && snapshot.name.startsWith(snapshot.providerId));
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("article", {
		className: className ? `trove-progress-row ${className}` : "trove-progress-row",
		"data-testid": "progress-row",
		"data-job-id": snapshot.id,
		"data-state": snapshot.state,
		"data-stale": snapshot.isStale ? "true" : "false",
		"data-waiting-reason": snapshot.waitingReason,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-progress-header",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-progress-title-group",
					children: [
						hasTargetsSection && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn trove-btn-quiet",
							"aria-expanded": isExpanded,
							"aria-controls": targetsRegionId,
							"aria-label": isExpanded ? `Collapse targets for ${snapshot.name}` : `Expand targets for ${snapshot.name}`,
							"data-testid": "progress-expand-toggle",
							onClick: toggleExpand,
							children: isExpanded ? "▾" : "▸"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-progress-title",
							title: snapshot.name,
							children: snapshot.name
						}),
						originLabel && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							"data-testid": "progress-origin-badge",
							"data-origin": snapshot.origin ?? void 0,
							"data-tone": "neutral",
							children: originLabel
						}),
						showProviderBadge && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							"data-testid": "progress-provider-badge",
							"data-tone": "neutral",
							children: shortProvider
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							"data-testid": "progress-stage-badge",
							"data-tone": "accent",
							children: snapshot.phase
						}),
						badge && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							"data-testid": "progress-status-badge",
							"data-tone": badge.tone,
							children: badge.label
						})
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-progress-actions",
					children: [
						onPause && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: caps?.canPause ?? false,
							disabledReason: caps?.disabledReasons?.pause ?? "Pause unavailable for this job",
							onClick: onPause,
							"data-testid": "progress-action-pause",
							children: "Pause"
						}),
						onResume && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: caps?.canResume ?? false,
							disabledReason: caps?.disabledReasons?.resume ?? "Resume unavailable for this job",
							onClick: onResume,
							"data-testid": "progress-action-resume",
							children: "Resume"
						}),
						onRetry && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: caps?.canRetry ?? false,
							disabledReason: caps?.disabledReasons?.retry ?? "Retry unavailable for this job",
							onClick: onRetry,
							"data-testid": "progress-action-retry",
							children: "Retry"
						}),
						onCancel && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: caps?.canCancel ?? false,
							disabledReason: caps?.disabledReasons?.cancel ?? "Cancel unavailable for this job",
							variant: "danger",
							onClick: onCancel,
							"data-testid": "progress-action-cancel",
							children: "Cancel"
						}),
						onViewBatch && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: caps?.canViewBatch ?? true,
							disabledReason: caps?.disabledReasons?.viewBatch ?? "Batch results unavailable",
							variant: "primary",
							onClick: onViewBatch,
							"data-testid": "progress-action-view-batch",
							children: "View batch"
						})
					]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-progress-track",
				role: "progressbar",
				"aria-label": `${snapshot.name} progress`,
				"aria-valuemin": 0,
				"aria-valuemax": 100,
				"aria-valuenow": pct.value ?? void 0,
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "trove-progress-fill",
					"data-indeterminate": isIndeterminate ? "true" : "false",
					style: pct.value !== null ? { width: `${pct.value}%` } : void 0
				})
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-progress-metrics",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						"data-testid": "progress-amount",
						children: [formatAmount(snapshot.completed, unit), totalText ? ` / ${totalText}` : ""]
					}),
					pct.label && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"data-testid": "progress-percent",
						children: pct.label
					}),
					primaryRate && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"data-testid": "progress-rate",
						children: primaryRate
					}),
					secondaryItemsRate && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"data-testid": "progress-items-rate",
						children: secondaryItemsRate
					}),
					etaLabel && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"data-testid": "progress-eta",
						children: etaLabel
					}),
					snapshot.targetsKnown !== void 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						"data-testid": "progress-targets-count",
						children: [
							snapshot.targetsDone ?? 0,
							" / ",
							snapshot.targetsKnown,
							snapshot.targetsFinal === false ? "+" : "",
							" targets"
						]
					}),
					snapshot.bytesRetried !== void 0 && snapshot.bytesRetried > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						"data-testid": "progress-retried",
						children: ["Retried ", formatBytes(snapshot.bytesRetried)]
					}),
					snapshot.errorId && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						className: "trove-error-id",
						children: ["Error ID: ", snapshot.errorId]
					})
				]
			}),
			snapshot.stageMeters && snapshot.stageMeters.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-progress-stages",
				"data-testid": "progress-stage-meters",
				"data-compact": compact ? "true" : "false",
				children: snapshot.stageMeters.map((meter) => {
					const mRate = !(rateStopped || RATE_BLOCKING_REASONS.has(meter.waitingReason) || Boolean(meter.etaKind && RATE_BLOCKING_ETA_KINDS.has(meter.etaKind))) ? formatRate(meter.ratePerSec, meter.unit) : null;
					const mEta = resolveEtaDisplay(meter.etaSeconds, meter.etaBasis, meter.waitingReason, snapshot.isStale, snapshot.state, meter.etaKind);
					const mTotalText = meter.total != null ? `${meter.totalKind === "estimated" ? "~" : ""}${formatAmount(meter.total, meter.unit)}` : null;
					return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						"data-testid": "progress-stage-meter",
						"data-stage-phase": meter.phase,
						"data-stage-unit": meter.unit,
						children: [
							meter.phase,
							": ",
							formatAmount(meter.completed, meter.unit),
							mTotalText ? ` / ${mTotalText}` : "",
							mRate ? ` · ${mRate}` : "",
							mEta ? ` · ${mEta}` : "",
							!snapshot.isStale && meter.waitingReason !== "none" && meter.waitingReason !== "estimating" ? ` · ${meter.waitingReason}` : "",
							meter.bytesRetried !== void 0 && meter.bytesRetried > 0 ? ` · Retried ${formatBytes(meter.bytesRetried)}` : ""
						]
					}, `${meter.phase}-${meter.unit}-${meter.stageInstance ?? 0}`);
				})
			}),
			isExpanded && hasTargetsSection && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				id: targetsRegionId,
				className: "trove-progress-targets",
				"data-testid": "progress-targets",
				children: [targets.map((target) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)(TargetRow, {
					target,
					parentStale: snapshot.isStale
				}, target.targetKey)), snapshot.hasMoreTargets && onLoadMoreTargets && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					"data-testid": "progress-load-more-targets",
					onClick: onLoadMoreTargets,
					children: "Load more targets"
				})]
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/components/src/LayoutPrimitives.tsx
/**
* Return true when an event originates from an interactive text input or editor
* so list/view keyboard shortcuts never hijack typing or IME input.
*/
function isEditableEventTarget(target) {
	if (!target || typeof target !== "object") return false;
	const el = target;
	const tag = el.tagName?.toUpperCase();
	if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return true;
	if (el.isContentEditable) return true;
	if (el.getAttribute?.("contenteditable") === "true") return true;
	return false;
}
/**
* Sticky draggable column header implementing A08 invariants:
* - Drag-resizing a column border NEVER triggers `onSort`.
* - Drag-reordering a column header NEVER triggers `onSort`.
* - Clicking a sortable column header without dragging dispatches `onSort(fieldKey)`.
*/
function VirtualListHeader({ columns, sortField, sortDirection, onSort, onResizeColumn, onResizeCommit, onReorderColumn, dragThresholdPx = 4, className }) {
	const suppressNextClickRef = (0, import_react.useRef)(false);
	const reorderOriginRef = (0, import_react.useRef)(null);
	const resizeOriginRef = (0, import_react.useRef)(null);
	const [draggingIndex, setDraggingIndex] = (0, import_react.useState)(null);
	const handleSortClick = (column) => {
		if (suppressNextClickRef.current) {
			suppressNextClickRef.current = false;
			return;
		}
		if (!column.sortable) return;
		onSort?.(column.fieldKey);
	};
	const handleCellPointerDown = (index, event) => {
		reorderOriginRef.current = {
			index,
			startX: event.clientX,
			moved: false
		};
	};
	const handleCellPointerMove = (event) => {
		const origin = reorderOriginRef.current;
		if (!origin) return;
		if (!origin.moved && Math.abs(event.clientX - origin.startX) >= dragThresholdPx) {
			origin.moved = true;
			suppressNextClickRef.current = true;
			setDraggingIndex(origin.index);
		}
	};
	const handleCellPointerUp = (targetIndex) => {
		const origin = reorderOriginRef.current;
		reorderOriginRef.current = null;
		setDraggingIndex(null);
		if (!origin || !origin.moved) return;
		suppressNextClickRef.current = true;
		if (origin.index !== targetIndex) onReorderColumn?.(origin.index, targetIndex);
	};
	const handleResizePointerDown = (column, event) => {
		event.stopPropagation();
		event.preventDefault();
		suppressNextClickRef.current = true;
		resizeOriginRef.current = {
			fieldKey: column.fieldKey,
			startX: event.clientX,
			startWidth: column.width,
			minWidth: column.minWidth,
			lastWidth: column.width
		};
		event.currentTarget.setPointerCapture?.(event.pointerId);
	};
	const handleResizePointerMove = (event) => {
		const origin = resizeOriginRef.current;
		if (!origin) return;
		event.stopPropagation();
		const nextWidth = Math.max(origin.minWidth, Math.round(origin.startWidth + (event.clientX - origin.startX)));
		if (nextWidth !== origin.lastWidth) {
			origin.lastWidth = nextWidth;
			onResizeColumn?.(origin.fieldKey, nextWidth);
		}
	};
	const handleResizePointerUp = (event) => {
		const origin = resizeOriginRef.current;
		if (!origin) return;
		event.stopPropagation();
		resizeOriginRef.current = null;
		suppressNextClickRef.current = true;
		onResizeCommit?.(origin.fieldKey, origin.lastWidth);
	};
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		role: "row",
		className: className ? `trove-list-header ${className}` : "trove-list-header",
		"data-testid": "virtual-list-header",
		children: columns.map((column, index) => {
			const isSorted = sortField === column.fieldKey;
			const ariaSort = isSorted ? sortDirection === "asc" ? "ascending" : "descending" : "none";
			return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				role: "columnheader",
				"aria-sort": column.sortable ? ariaSort : void 0,
				className: "trove-list-header-cell",
				"data-column-key": column.fieldKey,
				"data-dragging": draggingIndex === index ? "true" : "false",
				style: {
					width: `${column.width}px`,
					minWidth: `${column.minWidth}px`
				},
				draggable: Boolean(onReorderColumn),
				onPointerDown: (e) => handleCellPointerDown(index, e),
				onPointerMove: handleCellPointerMove,
				onPointerUp: () => handleCellPointerUp(index),
				onDragStart: (e) => {
					suppressNextClickRef.current = true;
					setDraggingIndex(index);
					e.dataTransfer?.setData("text/plain", String(index));
				},
				onDragOver: (e) => {
					if (onReorderColumn) e.preventDefault();
				},
				onDrop: (e) => {
					e.preventDefault();
					const raw = e.dataTransfer?.getData("text/plain");
					const from = raw !== void 0 && raw !== "" ? Number(raw) : draggingIndex;
					setDraggingIndex(null);
					suppressNextClickRef.current = true;
					if (from !== null && Number.isInteger(from) && from !== index) onReorderColumn?.(from, index);
				},
				onDragEnd: () => {
					setDraggingIndex(null);
				},
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
					type: "button",
					className: "trove-list-header-button",
					disabled: !column.sortable,
					"data-sort-button": column.fieldKey,
					onClick: () => handleSortClick(column),
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: column.label }), isSorted && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						"aria-hidden": "true",
						children: sortDirection === "asc" ? "↑" : "↓"
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					role: "separator",
					"aria-orientation": "vertical",
					"aria-label": `Resize ${column.label} column`,
					className: "trove-list-resize-handle",
					"data-resize-handle": column.fieldKey,
					onPointerDown: (e) => handleResizePointerDown(column, e),
					onPointerMove: handleResizePointerMove,
					onPointerUp: handleResizePointerUp,
					onPointerCancel: handleResizePointerUp,
					onClick: (e) => {
						e.stopPropagation();
						suppressNextClickRef.current = false;
					}
				})]
			}, column.fieldKey);
		})
	});
}
/**
* Keyboard-navigable list container supporting ArrowUp, ArrowDown, Home, End, and Enter
* while skipping events inside editable inputs or IME composition.
*/
function KeyboardList({ ariaLabel, rowIds, selectedRowId, onSelectRow, onActivateRow, onKeyShortcut, children, className }) {
	const handleKeyDown = (0, import_react.useCallback)((event) => {
		if (isEditableEventTarget(event.target)) return;
		if (event.nativeEvent?.isComposing) return;
		const currentIndex = selectedRowId ? rowIds.indexOf(selectedRowId) : -1;
		if (event.key === "ArrowDown") {
			event.preventDefault();
			const nextId = rowIds[currentIndex < 0 ? 0 : Math.min(rowIds.length - 1, currentIndex + 1)];
			if (nextId !== void 0) onSelectRow(nextId);
			return;
		}
		if (event.key === "ArrowUp") {
			event.preventDefault();
			const prevId = rowIds[currentIndex <= 0 ? 0 : currentIndex - 1];
			if (prevId !== void 0) onSelectRow(prevId);
			return;
		}
		if (event.key === "Home") {
			event.preventDefault();
			const firstId = rowIds[0];
			if (firstId !== void 0) onSelectRow(firstId);
			return;
		}
		if (event.key === "End") {
			event.preventDefault();
			const lastId = rowIds[rowIds.length - 1];
			if (lastId !== void 0) onSelectRow(lastId);
			return;
		}
		if (event.key === "Enter" && selectedRowId) {
			event.preventDefault();
			onActivateRow?.(selectedRowId);
			return;
		}
		onKeyShortcut?.(event, selectedRowId ?? null);
	}, [
		onActivateRow,
		onKeyShortcut,
		onSelectRow,
		rowIds,
		selectedRowId
	]);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		role: "listbox",
		"aria-label": ariaLabel,
		tabIndex: 0,
		className: className ? `trove-list ${className}` : "trove-list",
		onKeyDown: handleKeyDown,
		children
	});
}
function KeyboardListRow({ rowId, selected, onSelect, onActivate, children, className }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		role: "option",
		"aria-selected": selected,
		tabIndex: selected ? 0 : -1,
		"data-row-id": rowId,
		className: className ? `trove-list-row ${className}` : "trove-list-row",
		onClick: () => onSelect(rowId),
		onDoubleClick: () => onActivate?.(rowId),
		children
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/types.ts
const MAX_U64 = 18446744073709551615n;
/**
* Convert a peer ID (`string | bigint | number`) into a lossless decimal string
* matching `trove-ui`'s `u64` wire representation.
*/
function normalizePeerId(peerId) {
	if (typeof peerId === "string") return peerId;
	if (typeof peerId === "bigint") {
		if (peerId < 0n || peerId > MAX_U64) throw new RangeError(`peer_id out of u64 range: ${peerId.toString()}`);
		return peerId.toString(10);
	}
	if (!Number.isSafeInteger(peerId) || peerId < 0) throw new RangeError(`Numeric peer_id (${peerId}) is not a non-negative safe integer; pass a decimal string or bigint`);
	return String(peerId);
}
function normalizeItemPeerVersion(entry) {
	return {
		peer_id: normalizePeerId(entry.peer_id),
		counter: entry.counter
	};
}
/**
* Normalize an `ItemVersion` frontier so every `peer_id` is a lossless decimal string.
*/
function normalizeItemVersion(version) {
	if (!version || version.length === 0) return [];
	return version.map(normalizeItemPeerVersion);
}
function normalizeScopedOrder(order) {
	return {
		scope: order.scope ?? [],
		kind: order.kind
	};
}
function normalizeAppViewQuery(query) {
	return {
		...query?.where !== void 0 ? { where: query.where } : {},
		groups: query?.groups ?? [],
		orders: (query?.orders ?? []).map(normalizeScopedOrder),
		...query?.group_tz !== void 0 ? { group_tz: query.group_tz } : {}
	};
}
function normalizeViewPresentation(presentation) {
	return {
		layout: presentation.layout,
		fields: presentation.fields ?? [],
		inspector: presentation.inspector ?? []
	};
}
function normalizeViewMountSpec(mount) {
	return {
		...mount,
		subroot: mount.subroot ?? [],
		publish: mount.publish ?? false
	};
}
/**
* Normalize a Rust-serialized `ViewSpec`, filling in empty arrays omitted by
* `#[serde(default, skip_serializing_if = "Vec::is_empty")]` (such as root
* `ScopedOrder.scope`, `ViewPresentation.fields`, `ViewPresentation.inspector`,
* `AppViewQuery.groups`, `AppViewQuery.orders`, `ViewSpec.actions`, and `ViewMountSpec.subroot`).
*/
function normalizeViewSpec(spec) {
	return {
		...spec,
		query: normalizeAppViewQuery(spec.query),
		presentation: normalizeViewPresentation(spec.presentation),
		actions: spec.actions ?? [],
		mount: spec.mount ? normalizeViewMountSpec(spec.mount) : null
	};
}
function normalizeUndoToken(token) {
	return {
		...token,
		confirmed_version: normalizeItemVersion(token.confirmed_version)
	};
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/useSnapshotInput.ts
const NOOP_UNSUBSCRIBE = () => {};
const NOOP_SUBSCRIBE = () => NOOP_UNSUBSCRIBE;
/**
* Resolve either a direct immutable snapshot prop or a reactive `StoreAdapter<T>`
* via `useSnapshotStore` without conditional hooks.
*/
function useSnapshotInput(input) {
	const store = input.store;
	const snapshot = input.snapshot;
	return useSnapshotStore((0, import_react.useMemo)(() => store ?? {
		getSnapshot: () => snapshot,
		getServerSnapshot: () => snapshot,
		subscribe: NOOP_SUBSCRIBE
	}, [store, snapshot]));
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/ViewBrowserPanel.tsx
function formatFieldDisplayValue(value) {
	switch (value.kind) {
		case "text": return value.value;
		case "integer": return String(value.value);
		case "boolean": return value.value ? "Yes" : "No";
		case "timestamp_ms":
			if (!Number.isFinite(value.value)) return "—";
			return new Date(value.value).toISOString().slice(0, 10);
		case "duration_ms": {
			const totalSec = Math.max(0, Math.floor(value.value / 1e3));
			const mins = Math.floor(totalSec / 60);
			const secs = totalSec % 60;
			return `${mins}:${String(secs).padStart(2, "0")}`;
		}
		case "string_list": return (value.values ?? []).join(", ");
		case "rating100": return describeRating100(value.value).label;
		case "progress": return value.stale ? `${value.label} (stale)` : value.percent !== null ? `${value.label} (${Math.floor(value.percent)}%)` : value.label;
		case "empty": return "—";
		case "unauthorized": return "Unauthorized";
		case "loading": return "Loading…";
		case "stale": return "Stale";
		case "failed": return value.message;
	}
}
function formatRowField(field) {
	return formatFieldDisplayValue(field.value);
}
const LAYOUT_LABELS = {
	list: "List",
	gallery: "Gallery",
	column: "Column"
};
function ViewBrowserPanel(props) {
	const { onIntent, onRateRow, onClearRowRating, onOpenMedia, onRunRowAction, onSortColumn, sortField, sortDirection, onOpenViewEditor, onReRandomize, canRate, rateDisabledReason, canEditView, editDisabledReason, searchDebounceMs = 250, renderRowThumbnail, className } = props;
	const snapshot = useSnapshotInput(props);
	const [draftQuery, setDraftQuery] = (0, import_react.useState)(snapshot.search.query_text);
	const isComposingRef = (0, import_react.useRef)(false);
	const debounceTimerRef = (0, import_react.useRef)(null);
	(0, import_react.useEffect)(() => {
		if (!isComposingRef.current) setDraftQuery(snapshot.search.query_text);
	}, [snapshot.search.query_text, snapshot.search.is_active]);
	const clearPendingDebounce = (0, import_react.useCallback)(() => {
		if (debounceTimerRef.current !== null) {
			clearTimeout(debounceTimerRef.current);
			debounceTimerRef.current = null;
		}
	}, []);
	(0, import_react.useEffect)(() => clearPendingDebounce, [clearPendingDebounce]);
	const dispatchSearchNow = (0, import_react.useCallback)((text) => {
		clearPendingDebounce();
		onIntent({
			kind: "update_search_text",
			text
		});
		onIntent({ kind: "submit_search" });
	}, [clearPendingDebounce, onIntent]);
	const scheduleSearch = (0, import_react.useCallback)((text) => {
		clearPendingDebounce();
		debounceTimerRef.current = setTimeout(() => {
			debounceTimerRef.current = null;
			onIntent({
				kind: "update_search_text",
				text
			});
			onIntent({ kind: "submit_search" });
		}, searchDebounceMs);
	}, [
		clearPendingDebounce,
		onIntent,
		searchDebounceMs
	]);
	const handleSearchChange = (nextText, nativeComposing) => {
		setDraftQuery(nextText);
		if (isComposingRef.current || nativeComposing) return;
		scheduleSearch(nextText);
	};
	const handleCompositionStart = () => {
		isComposingRef.current = true;
		clearPendingDebounce();
	};
	const handleCompositionEnd = (finalText) => {
		isComposingRef.current = false;
		setDraftQuery(finalText);
		scheduleSearch(finalText);
	};
	const handleSearchKeyDown = (event) => {
		if (isComposingRef.current || event.nativeEvent?.isComposing) return;
		if (event.key === "Enter") {
			event.preventDefault();
			dispatchSearchNow(draftQuery);
		} else if (event.key === "Escape") {
			event.preventDefault();
			clearPendingDebounce();
			onIntent({ kind: "exit_search" });
		}
	};
	const effectiveCanRate = (canRate ?? true) && snapshot.capabilities.can_rate;
	const effectiveCanEdit = (canEditView ?? true) && snapshot.capabilities.can_edit_view;
	const snapshotRows = snapshot.rows ?? [];
	const snapshotSections = snapshot.sections ?? [];
	const supportedLayouts = snapshot.capabilities.supported_layouts ?? [];
	const visibleColumns = snapshot.list_columns?.visible_columns ?? [];
	const rowIds = (0, import_react.useMemo)(() => snapshotRows.map((r) => r.row_id), [snapshotRows]);
	const rowsById = (0, import_react.useMemo)(() => {
		const map = /* @__PURE__ */ new Map();
		for (const row of snapshotRows) map.set(row.row_id, row);
		return map;
	}, [snapshotRows]);
	const headerColumns = (0, import_react.useMemo)(() => visibleColumns.map((col) => ({
		fieldKey: col.field_key,
		label: col.label,
		width: col.width,
		minWidth: col.min_width,
		sortable: col.sortable
	})), [visibleColumns]);
	const activateRow = (0, import_react.useCallback)((rowId) => {
		const row = rowsById.get(rowId);
		if (row && onOpenMedia) onOpenMedia(row);
		else onIntent({
			kind: "open_media",
			row_id: rowId,
			member_index: null
		});
	}, [
		onIntent,
		onOpenMedia,
		rowsById
	]);
	const handleListShortcut = (0, import_react.useCallback)((event, selectedRowId) => {
		if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "f") {
			if (snapshot.capabilities.can_search) {
				event.preventDefault();
				onIntent({ kind: "enter_search" });
			}
			return;
		}
		if (event.metaKey || event.ctrlKey || event.altKey) return;
		if (!selectedRowId || !effectiveCanRate) return;
		const row = rowsById.get(selectedRowId);
		if (!row) return;
		if (event.key >= "1" && event.key <= "5") {
			event.preventDefault();
			onRateRow?.(row, Number(event.key));
		} else if (event.key === "0") {
			event.preventDefault();
			onClearRowRating?.(row);
		}
	}, [
		effectiveCanRate,
		onClearRowRating,
		onIntent,
		onRateRow,
		rowsById,
		snapshot.capabilities.can_search
	]);
	const handleContainerKeyDown = (0, import_react.useCallback)((event) => {
		if (isEditableEventTarget(event.target)) return;
		if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "f") {
			if (snapshot.capabilities.can_search) {
				event.preventDefault();
				onIntent({ kind: "enter_search" });
			}
		}
	}, [onIntent, snapshot.capabilities.can_search]);
	const renderRefreshNotice = () => {
		const notice = snapshot.refresh_notice;
		if (!notice) return null;
		let message = "View update available";
		if (notice.notice === "new_items_available") message = "New items are available in this library.";
		else if (notice.notice === "definition_updated") message = "View definition was updated.";
		else if (notice.notice === "seed_updated") message = `Random order seed updated for scope [${(notice.scope ?? []).join(", ") || "root"}].`;
		else if (notice.notice === "cursor_invalidated") message = "Pagination cursor changed; refresh to relocate from your anchor.";
		return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
			className: "trove-banner",
			"data-tone": "accent",
			role: "status",
			"data-testid": "refresh-notice",
			children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: message }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				onClick: () => onIntent({ kind: "refresh" }),
				children: "Refresh"
			})]
		});
	};
	const renderPhaseBody = () => {
		const { phase, search, layout } = snapshot;
		const rows = snapshotRows;
		const sections = snapshotSections;
		if (phase.phase === "index_preparing" || search.is_active && search.readiness === "preparing") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, { kind: "index_preparing" });
		if ((phase.phase === "index_catching_up" || search.is_active && search.readiness === "catching_up") && rows.length === 0) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, { kind: "index_catching_up" });
		if (phase.phase === "disconnected") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
			kind: "disconnected",
			action: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				onClick: () => onIntent({ kind: "refresh" }),
				children: "Retry"
			})
		});
		if (phase.phase === "permission_denied") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, { kind: "permission_denied" });
		if (phase.phase === "stale") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
			kind: "stale",
			action: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				onClick: () => onIntent({ kind: "refresh" }),
				children: "Reload view"
			})
		});
		if (phase.phase === "error") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
			kind: "error",
			description: phase.error.message,
			errorId: phase.error.error_id ?? null,
			action: phase.error.retryable ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				onClick: () => onIntent({ kind: "refresh" }),
				children: "Retry"
			}) : void 0
		});
		if (phase.phase === "loading" && rows.length === 0) return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
			role: "status",
			className: "trove-empty-state",
			"data-testid": "view-loading",
			children: [
				"Loading ",
				snapshot.title,
				"…"
			]
		});
		if (layout === "column" && snapshot.column_navigator) {
			const nav = snapshot.column_navigator;
			const navColumns = nav.columns ?? [];
			const collapsedAncestors = nav.breadcrumb_collapsed_ancestors ?? [];
			const visibleColumnIndices = nav.visible_column_indices ?? [];
			return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				"data-testid": "view-column-layout",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					style: { marginBottom: "8px" },
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn",
						disabled: navColumns.length <= 1 && !nav.inspector_file,
						onClick: () => onIntent({ kind: "column_back" }),
						children: "Back"
					}), collapsedAncestors.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-disabled-reason",
						"data-testid": "column-breadcrumbs",
						children: collapsedAncestors.join(" / ")
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-column-browser",
					children: [visibleColumnIndices.map((colIdx) => {
						const col = navColumns[colIdx];
						if (!col) return null;
						const colRows = col.rows ?? [];
						return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
							className: "trove-column-pane",
							"aria-label": col.title,
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
									className: "trove-section-header",
									children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: col.title }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: colRows.length })]
								}),
								colRows.map((row) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-list-row",
									"aria-selected": col.selection === row.row_id,
									onClick: () => onIntent({
										kind: "column_select_entry",
										column_index: col.column_index,
										row_id: row.row_id
									}),
									onDoubleClick: () => activateRow(row.row_id),
									children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
										className: "trove-row-title",
										children: row.title
									})
								}, row.row_id)),
								col.has_more && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn trove-btn-quiet",
									onClick: () => onIntent({
										kind: "column_request_page",
										column_index: col.column_index
									}),
									children: "Load more"
								})
							]
						}, `${col.column_index}-${col.title}`);
					}), nav.inspector_file && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("aside", {
						className: "trove-column-pane",
						"aria-label": "Selected file preview",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "trove-section-header",
							children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: "File" })
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							style: { padding: "10px" },
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: nav.inspector_file.title }), nav.inspector_file.subtitle && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
								className: "trove-row-subtitle",
								children: nav.inspector_file.subtitle
							})]
						})]
					})]
				})]
			});
		}
		if (rows.length === 0 || phase.phase === "empty") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, { kind: "empty" });
		if (layout === "gallery") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(KeyboardList, {
			ariaLabel: `${snapshot.title} gallery`,
			rowIds,
			selectedRowId: snapshot.selection,
			onSelectRow: (rowId) => onIntent({
				kind: "select",
				row_id: rowId
			}),
			onActivateRow: activateRow,
			onKeyShortcut: handleListShortcut,
			className: "trove-gallery-grid",
			children: rows.map((row) => {
				const selected = snapshot.selection === row.row_id;
				return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					role: "option",
					"aria-selected": selected,
					tabIndex: selected ? 0 : -1,
					"data-row-id": row.row_id,
					className: "trove-gallery-card",
					onClick: () => onIntent({
						kind: "select",
						row_id: row.row_id
					}),
					onDoubleClick: () => activateRow(row.row_id),
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "trove-gallery-thumb",
							children: renderRowThumbnail ? renderRowThumbnail(row) : row.media_ref?.media_kind ?? "No preview"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-row-title",
							children: row.title
						}),
						row.fields && row.fields.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "trove-row-fields",
							children: row.fields.map((field) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: formatRowField(field) }, field.key))
						})
					]
				}, row.row_id);
			})
		});
		return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
			"data-testid": "view-list-layout",
			"data-compact": snapshot.list_columns.is_compact ? "true" : "false",
			children: [
				snapshot.list_columns.show_sticky_header && headerColumns.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(VirtualListHeader, {
					columns: headerColumns,
					sortField: sortField ?? null,
					sortDirection: sortDirection ?? null,
					...onSortColumn ? { onSort: onSortColumn } : {},
					onResizeColumn: (fieldKey, width) => onIntent({
						kind: "resize_list_column",
						field_key: fieldKey,
						width
					}),
					onReorderColumn: (fromIndex, toIndex) => onIntent({
						kind: "reorder_list_column",
						from_index: fromIndex,
						to_index: toIndex
					})
				}),
				sections.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					"data-testid": "view-sections",
					children: sections.map((section) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-section-header",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [section.label, section.continued_from_previous ? " (continued)" : ""] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: section.total_items })]
					}, section.section_id))
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)(KeyboardList, {
					ariaLabel: `${snapshot.title} rows`,
					rowIds,
					selectedRowId: snapshot.selection,
					onSelectRow: (rowId) => onIntent({
						kind: "select",
						row_id: rowId
					}),
					onActivateRow: activateRow,
					onKeyShortcut: handleListShortcut,
					children: rows.map((row) => {
						const selected = snapshot.selection === row.row_id;
						return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(KeyboardListRow, {
							rowId: row.row_id,
							selected,
							onSelect: (id) => onIntent({
								kind: "select",
								row_id: id
							}),
							onActivate: activateRow,
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
									className: "trove-row-main",
									children: [renderRowThumbnail && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
										className: "trove-row-thumb",
										children: renderRowThumbnail(row)
									}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
										className: "trove-row-title-block",
										children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
											className: "trove-row-title",
											children: row.title
										}), row.subtitle && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
											className: "trove-row-subtitle",
											children: row.subtitle
										})]
									})]
								}),
								row.fields && row.fields.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
									className: "trove-row-fields",
									children: row.fields.map((field) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
										"data-field-key": field.key,
										children: formatRowField(field)
									}, field.key))
								}),
								row.badges && row.badges.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
									className: "trove-toolbar-group",
									children: row.badges.map((badge) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
										className: "trove-badge",
										"data-tone": badge.tone,
										children: badge.label
									}, badge.key))
								}),
								row.available_actions && row.available_actions.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
									className: "trove-toolbar-group",
									onClick: (e) => e.stopPropagation(),
									children: row.available_actions.map((action) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
										allowed: action.enabled,
										disabledReason: action.disabled_reason ?? null,
										"data-row-action": action.key,
										onClick: () => onRunRowAction?.(row, action),
										children: action.key
									}, action.key))
								})
							]
						}, row.row_id);
					})
				})
			]
		});
	};
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: className ? `trove-panel ${className}` : "trove-panel",
		"aria-label": snapshot.title,
		"data-testid": "view-browser-panel",
		"data-session-id": snapshot.session_id,
		"data-layout": snapshot.layout,
		onKeyDown: handleContainerKeyDown,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", {
							className: "trove-panel-title",
							children: snapshot.title
						}),
						snapshot.search.is_active && snapshot.search.readiness === "catching_up" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: "IndexCatchingUp" }),
						!effectiveCanRate && rateDisabledReason && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-disabled-reason",
							"data-testid": "view-rate-disabled-reason",
							children: rateDisabledReason
						})
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [
						supportedLayouts.length > 1 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							role: "group",
							"aria-label": "View layout",
							className: "trove-toolbar-group",
							children: supportedLayouts.map((mode) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: mode === snapshot.layout ? "trove-btn trove-btn-primary" : "trove-btn",
								"aria-pressed": mode === snapshot.layout,
								"data-layout-button": mode,
								onClick: () => onIntent({
									kind: "set_layout",
									layout: mode
								}),
								children: LAYOUT_LABELS[mode]
							}, mode))
						}),
						snapshot.capabilities.can_search && (snapshot.search.input_expanded ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "trove-toolbar-group",
							"data-testid": "search-bar",
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
								type: "search",
								className: "trove-input",
								"aria-label": "Search view",
								placeholder: "Search…",
								value: draftQuery,
								"data-testid": "view-search-input",
								onChange: (e) => {
									const native = e.nativeEvent;
									handleSearchChange(e.target.value, Boolean(native?.isComposing));
								},
								onCompositionStart: handleCompositionStart,
								onCompositionEnd: (e) => handleCompositionEnd(e.currentTarget.value),
								onKeyDown: handleSearchKeyDown,
								onBlur: () => onIntent({ kind: "collapse_search_input" })
							}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn trove-btn-quiet",
								"aria-label": "Exit search",
								"data-testid": "view-search-exit",
								onMouseDown: (e) => e.preventDefault(),
								onClick: () => {
									clearPendingDebounce();
									onIntent({ kind: "exit_search" });
								},
								children: "Esc"
							})]
						}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn",
							"aria-label": "Search",
							"data-testid": "view-search-trigger",
							"data-search-active": snapshot.search.is_active ? "true" : "false",
							onClick: () => onIntent({ kind: "enter_search" }),
							children: snapshot.search.is_active ? `Search: ${snapshot.search.query_text}` : "Search"
						})),
						onReRandomize && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: snapshot.capabilities.can_rerandomize,
							disabledReason: "Re-randomize is only available for views with a random order rule",
							"data-testid": "view-rerandomize-button",
							onClick: onReRandomize,
							children: "Re-randomize"
						}),
						onOpenViewEditor && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: effectiveCanEdit,
							disabledReason: editDisabledReason ?? "Editing is disabled for this view source",
							"data-testid": "view-edit-button",
							onClick: onOpenViewEditor,
							children: "Edit view"
						})
					]
				})]
			}),
			renderRefreshNotice(),
			snapshot.media_error && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: snapshot.media_error.message }), snapshot.media_error.error_id && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
					className: "trove-error-id",
					children: snapshot.media_error.error_id
				})]
			}),
			renderPhaseBody(),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("footer", {
				className: "trove-pagination",
				"data-testid": "view-pagination",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn",
						disabled: !snapshot.has_previous,
						"data-testid": "view-page-prev",
						onClick: () => onIntent({
							kind: "request_page",
							direction: { direction: "prev" }
						}),
						children: "Previous page"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
						snapshotRows.length,
						" shown · ",
						snapshot.total_rows,
						" total"
					] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn",
						disabled: !snapshot.has_next,
						"data-testid": "view-page-next",
						onClick: () => onIntent({
							kind: "request_page",
							direction: { direction: "next" }
						}),
						children: "Next page"
					})
				]
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/InspectorPanel.tsx
function resolvedWorkId(disambiguation) {
	if (disambiguation.kind === "single_work") return disambiguation.work_id;
	if (disambiguation.kind === "ambiguous_multi_work") return disambiguation.chosen_work_id ?? null;
	return null;
}
function humanizeRatingReason(code) {
	switch (code) {
		case "select_work_to_disambiguate": return "Select a specific Work below before rating";
		case "orphan_file_no_work": return "Orphan file (preview only) — cannot be rated without a Work binding";
		case "rating100_locked": return "Rating field is locked";
		case "not_a_work": return "Selected entity is not a Work";
		case "no_selection": return "Select an item to inspect";
		default: return code ?? null;
	}
}
function InspectorPanel(props) {
	const { onIntent, onRateWork, onClearWorkRating, onOpenMember, onSelectRelation, canWriteRating = true, writeDisabledReason, pendingRating = false, renderThumbnail, className } = props;
	const snapshot = useSnapshotInput(props);
	const { phase, detail } = snapshot;
	if (phase.phase === "empty" || phase.phase === "closed") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("aside", {
		className: className ? `trove-inspector ${className}` : "trove-inspector",
		"data-testid": "inspector-panel",
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
			kind: "empty",
			title: "Nothing selected",
			description: "Select a Work, file, or cluster to inspect metadata, relations, and rating."
		})
	});
	if (phase.phase === "loading") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("aside", {
		className: className ? `trove-inspector ${className}` : "trove-inspector",
		"data-testid": "inspector-panel",
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			role: "status",
			children: "Loading inspector details…"
		})
	});
	if (phase.phase === "permission_denied") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("aside", {
		className: className ? `trove-inspector ${className}` : "trove-inspector",
		"data-testid": "inspector-panel",
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, { kind: "permission_denied" })
	});
	if (phase.phase === "error") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("aside", {
		className: className ? `trove-inspector ${className}` : "trove-inspector",
		"data-testid": "inspector-panel",
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
			kind: "error",
			description: phase.error.message,
			errorId: phase.error.error_id ?? null
		})
	});
	if (!detail) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("aside", {
		className: className ? `trove-inspector ${className}` : "trove-inspector",
		"data-testid": "inspector-panel",
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
			kind: "empty",
			title: "No detail loaded"
		})
	});
	const workId = resolvedWorkId(detail.disambiguation);
	const lockedFields = detail.locked_fields ?? [];
	const relations = detail.relations ?? [];
	const fields = detail.fields ?? [];
	const members = detail.members ?? [];
	const expectedVersion = detail.expected_version != null ? normalizeItemVersion(detail.expected_version) : null;
	const ratingLocked = lockedFields.includes("rating100");
	const ratingDisabled = !snapshot.can_rate || !canWriteRating || workId === null;
	const effectiveDisabledReason = !canWriteRating ? writeDisabledReason ?? "Rating writes are unavailable in this host" : humanizeRatingReason(snapshot.rating_disabled_reason);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("aside", {
		className: className ? `trove-inspector ${className}` : "trove-inspector",
		"aria-label": "Item inspector",
		"data-testid": "inspector-panel",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-toolbar-group",
				style: { justifyContent: "space-between" },
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h3", {
					className: "trove-panel-title",
					children: detail.title
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-disabled-reason",
					children: [
						detail.source_provider ? `${detail.source_provider} · ` : "",
						detail.media_count,
						" ",
						detail.media_count === 1 ? "media item" : "media items"
					]
				})] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn trove-btn-quiet",
					"aria-label": "Clear inspector selection",
					onClick: () => onIntent({ kind: "clear" }),
					children: "×"
				})]
			}),
			renderThumbnail && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-gallery-thumb",
				children: renderThumbnail(detail)
			}),
			detail.disambiguation.kind === "orphan_file" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "inspector-orphan-indicator",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"Preview only — orphan file (",
					detail.disambiguation.file_id,
					") has no visible Work binding. Rating is disabled."
				] })
			}),
			detail.disambiguation.kind === "ambiguous_multi_work" && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-disambiguation-list",
				role: "radiogroup",
				"aria-label": "Select target Work",
				"data-testid": "inspector-disambiguation-picker",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: "This file belongs to multiple Works — choose one before rating:" }), (detail.disambiguation.candidates ?? []).map((candidate) => {
					const chosen = detail.disambiguation.kind === "ambiguous_multi_work" && detail.disambiguation.chosen_work_id === candidate.work_id;
					return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
						type: "button",
						role: "radio",
						"aria-checked": chosen,
						className: chosen ? "trove-btn trove-btn-primary" : "trove-btn",
						"data-candidate-work": candidate.work_id,
						onClick: () => onIntent({
							kind: "select_disambiguated_work",
							work_id: candidate.work_id
						}),
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: candidate.work_title }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
							"(",
							describeRating100(candidate.rating100).label,
							")"
						] })]
					}, candidate.work_id);
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
				"aria-label": "Rating",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(RatingControl, {
					rating100: detail.rating100,
					locked: ratingLocked,
					disabled: ratingDisabled,
					disabledReason: effectiveDisabledReason,
					pending: pendingRating,
					onRate: (stars) => {
						if (!workId) return;
						if (onRateWork) onRateWork(workId, stars, expectedVersion);
						else onIntent({
							kind: "prepare_write_action",
							action_key: "work.rate",
							params: { stars }
						});
					},
					onClear: () => {
						if (!workId) return;
						if (onClearWorkRating) onClearWorkRating(workId, expectedVersion);
						else onIntent({
							kind: "prepare_write_action",
							action_key: "work.clearRating",
							params: {}
						});
					}
				})
			}),
			relations.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
				"aria-label": "Relations",
				"data-testid": "inspector-relations",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "trove-chips",
					children: relations.map((rel) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
						type: "button",
						className: "trove-chip",
						"data-relation": rel.relation,
						onClick: () => onSelectRelation?.(rel),
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [rel.relation, ":"] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: rel.label })]
					}, `${rel.relation}:${rel.target_id}`))
				})
			}),
			fields.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("dl", {
				className: "trove-editor-section",
				"data-testid": "inspector-fields",
				children: fields.map((field) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					style: {
						display: "flex",
						justifyContent: "space-between",
						gap: "8px"
					},
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("dt", {
						className: "trove-disabled-reason",
						children: field.key
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("dd", {
						style: {
							margin: 0,
							fontSize: "12px"
						},
						children: field.value.kind === "text" ? field.value.value : field.value.kind === "integer" ? String(field.value.value) : field.value.kind === "rating100" ? describeRating100(field.value.value).label : field.value.kind === "string_list" ? (field.value.values ?? []).join(", ") : field.value.kind
					})]
				}, field.key))
			}),
			members.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("section", {
				"aria-label": "Work members",
				"data-testid": "inspector-members",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "trove-toolbar-group",
					style: {
						flexDirection: "column",
						alignItems: "stretch"
					},
					children: members.map((member) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
						type: "button",
						className: "trove-btn",
						style: { justifyContent: "space-between" },
						onClick: () => onOpenMember?.(member),
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: member.title }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							children: member.media_kind
						})]
					}, member.binding_id))
				})
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/ActionBarPanel.tsx
function defaultCommandId$1() {
	return `cmd-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}
function ActionBarPanel(props) {
	const { onIntent, actions = [], onRunAction, onReloadConflict, onUndo, createCommandId = defaultCommandId$1, syncStatus, className } = props;
	const snapshot = useSnapshotInput(props);
	const allCommands = Object.values(snapshot.commands ?? {});
	const pendingCommands = allCommands.filter((c) => c.status.status === "queued" || c.status.status === "pending");
	const uncertainCommands = allCommands.filter((c) => c.status.status === "unknown_awaiting_reconcile");
	const conflictCommands = allCommands.filter((c) => c.status.status === "failed" && (c.status.error.code === "conflict" || c.status.error.code === "version_changed"));
	const otherFailures = allCommands.filter((c) => c.status.status === "failed" && c.status.error.code !== "conflict" && c.status.error.code !== "version_changed");
	const undo = snapshot.latest_undo ?? null;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: className ? `trove-panel ${className}` : "trove-panel",
		"aria-label": "Action bar",
		"data-testid": "action-bar-panel",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-toolbar-group",
				children: [
					actions.map((action) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
						allowed: action.enabled,
						disabledReason: action.disabled_reason ?? null,
						"data-action-key": action.key,
						onClick: () => onRunAction?.(action),
						children: action.key
					}, action.key)),
					syncStatus && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: syncStatus }),
					pendingCommands.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						className: "trove-badge",
						"data-tone": "accent",
						"data-testid": "action-pending-badge",
						children: [pendingCommands.length, " pending"]
					}),
					uncertainCommands.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						className: "trove-toolbar-group",
						"data-testid": "action-uncertain-badge",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "trove-badge",
							"data-tone": "warning",
							children: [uncertainCommands.length, " awaiting verification"]
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn",
							onClick: () => onIntent({ kind: "reconcile_pending" }),
							children: "Reconcile"
						})]
					})
				]
			}),
			undo && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "accent",
				role: "status",
				"data-testid": "rating-undo-toast",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"Rating updated for ",
					undo.work_id,
					undo.retain_playback ? " (playback kept)" : "",
					" · Restore",
					" ",
					describeRating100(undo.restore_rating100).label
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn trove-btn-primary",
					"data-testid": "rating-undo-button",
					onClick: () => {
						const normalizedUndo = normalizeUndoToken(undo);
						if (onUndo) onUndo(normalizedUndo);
						else onIntent({
							kind: "dispatch_undo",
							new_command_id: createCommandId(),
							undo_token: normalizedUndo
						});
					},
					children: "Undo"
				})]
			}),
			conflictCommands.map((record) => {
				const message = record.status.status === "failed" ? record.status.error.message : "Version conflict";
				return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-banner",
					"data-tone": "error",
					role: "alert",
					"data-testid": "action-conflict-banner",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
						"Conflict on ",
						record.action_key,
						" (",
						record.target_entity_id,
						"): ",
						message
					] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-toolbar-group",
						children: [onReloadConflict && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn trove-btn-primary",
							"data-testid": "action-conflict-reload",
							onClick: () => onReloadConflict({
								...record,
								frozen: {
									...record.frozen,
									...record.frozen.expected_version !== void 0 ? { expected_version: record.frozen.expected_version === null ? null : normalizeItemVersion(record.frozen.expected_version) } : {}
								}
							}),
							children: "Reload latest"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn trove-btn-quiet",
							onClick: () => onIntent({
								kind: "dismiss_settled",
								command_id: record.command_id
							}),
							children: "Dismiss"
						})]
					})]
				}, record.command_id);
			}),
			otherFailures.map((record) => {
				if (record.status.status !== "failed") return null;
				return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-banner",
					"data-tone": "error",
					role: "alert",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
						record.action_key,
						" failed: ",
						record.status.error.message
					] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn trove-btn-quiet",
						onClick: () => onIntent({
							kind: "dismiss_settled",
							command_id: record.command_id
						}),
						children: "Dismiss"
					})]
				}, record.command_id);
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/ViewEditorPanel.tsx
const DEFAULT_SOURCES = [
	"works",
	"directory",
	"similar",
	"items",
	"subscriptions",
	"jobs"
];
const DEFAULT_FIELDS = [
	{
		key: "work.title",
		label: "Title",
		format: "text",
		sortable: true
	},
	{
		key: "work.rating100",
		label: "Rating",
		format: "rating",
		groupable: true,
		sortable: true
	},
	{
		key: "work.latestImport",
		label: "Latest Import",
		format: "date",
		groupable: true,
		sortable: true
	},
	{
		key: "work.mediaCount",
		label: "Media Count",
		format: "number",
		sortable: true
	},
	{
		key: "work.source",
		label: "Source",
		format: "badge",
		groupable: true,
		sortable: true
	},
	{
		key: "similarity",
		label: "Similarity Tier",
		format: "badge",
		groupable: true,
		sortable: true
	},
	{
		key: "savingsBand",
		label: "Savings Band",
		format: "badge",
		groupable: true,
		sortable: true
	},
	{
		key: "cluster",
		label: "Cluster",
		format: "text",
		groupable: true
	},
	{
		key: "clarityRank",
		label: "Clarity Rank",
		format: "number",
		sortable: true
	}
];
const DEFAULT_ACTIONS = [
	{
		key: "work.rate",
		label: "Rate Work (stars)",
		scope: "row",
		input: "stars"
	},
	{
		key: "work.clearRating",
		label: "Clear Work Rating",
		scope: "row"
	},
	{
		key: "item.open",
		label: "Open Item",
		scope: "row"
	},
	{
		key: "item.preview",
		label: "Preview Item",
		scope: "row"
	}
];
function sourceKindToViewSource(kind) {
	switch (kind) {
		case "items": return { kind: "Items" };
		case "works": return { kind: "Works" };
		case "directory": return { kind: "Directory" };
		case "search": return { kind: "Search" };
		case "similar": return { kind: "Similar" };
		case "subscriptions": return { kind: "Subscriptions" };
		case "jobs": return { kind: "Jobs" };
		case "job_targets": return { kind: "JobTargets" };
	}
}
function viewSourceToKind(source) {
	switch (source.kind) {
		case "Items": return "items";
		case "Works": return "works";
		case "Directory": return "directory";
		case "Search": return "search";
		case "Similar": return "similar";
		case "Subscriptions": return "subscriptions";
		case "Jobs": return "jobs";
		case "JobTargets": return "job_targets";
	}
}
function describePredicate(pred) {
	if (!pred) return "No filter (all visible items)";
	if ("all" in pred) return `ALL(${(pred.all ?? []).map(describePredicate).join(" AND ")})`;
	if ("any" in pred) return `ANY(${(pred.any ?? []).map(describePredicate).join(" OR ")})`;
	if ("not" in pred) return `NOT(${describePredicate(pred.not)})`;
	if ("time_range" in pred) return `${pred.time_range.field} in [${pred.time_range.timezone}]`;
	return `${pred.field} ${pred.op}${pred.value !== void 0 ? ` ${JSON.stringify(pred.value)}` : ""}`;
}
function defaultCommandId() {
	return `view-cmd-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
}
function ViewEditorPanel(props) {
	const { onIntent, onConflictRebase, availableSources = DEFAULT_SOURCES, availableFields = DEFAULT_FIELDS, availableActions = DEFAULT_ACTIONS, createCommandId = defaultCommandId, className } = props;
	const snapshot = useSnapshotInput(props);
	const { draft, permissions, phase, preview, source_change_impact: impact } = snapshot;
	const normalizedDraft = normalizeViewSpec(draft);
	const [minStarsDraft, setMinStarsDraft] = (0, import_react.useState)(4);
	const [newGroupField, setNewGroupField] = (0, import_react.useState)(availableFields[0]?.key ?? "work.source");
	const [newOrderField, setNewOrderField] = (0, import_react.useState)(availableFields[0]?.key ?? "work.rating100");
	const [newOrderDirection, setNewOrderDirection] = (0, import_react.useState)("desc");
	const [newPresentationField, setNewPresentationField] = (0, import_react.useState)(availableFields[0]?.key ?? "work.title");
	const [saveAsName, setSaveAsName] = (0, import_react.useState)(`${normalizedDraft.name} (Copy)`);
	const groups = normalizedDraft.query.groups;
	const orders = normalizedDraft.query.orders;
	const presentationFields = normalizedDraft.presentation.fields;
	const presentationInspector = normalizedDraft.presentation.inspector;
	const actions = normalizedDraft.actions;
	const validationErrors = snapshot.validation_errors ?? [];
	const orderTargets = snapshot.order_targets ?? [];
	const invalidatedOrderIndices = snapshot.invalidated_order_indices ?? [];
	const invalidPredicateFields = impact?.invalid_predicate_fields ?? [];
	const invalidGroups = impact?.invalid_groups ?? [];
	const invalidOrderIndices = impact?.invalid_order_indices ?? [];
	const invalidPresentationFields = impact?.invalid_presentation_fields ?? [];
	const invalidInspectorFields = impact?.invalid_inspector_fields ?? [];
	const invalidActions = impact?.invalid_actions ?? [];
	const hasSourceImpact = invalidPredicateFields.length > 0 || invalidGroups.length > 0 || invalidOrderIndices.length > 0 || invalidPresentationFields.length > 0 || invalidInspectorFields.length > 0 || invalidActions.length > 0;
	const mountDiff = preview?.mount_diff ?? null;
	const showMountDiffGate = snapshot.mount_plan_changed || snapshot.mount_confirmation_required || mountDiff !== null;
	const saveBlockedReason = !permissions.can_write_views ? "Read-only permission: use Save As to create a copy" : validationErrors.length > 0 ? validationErrors[0] ?? "Resolve validation errors before saving" : snapshot.mount_confirmation_required && !snapshot.mount_changes_confirmed ? "Preview and confirm directory mount changes before saving" : null;
	const canSave = saveBlockedReason === null && phase.phase !== "saving";
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: className ? `trove-panel ${className}` : "trove-panel",
		"aria-label": "View editor",
		"data-testid": "view-editor-panel",
		"data-phase": phase.phase,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					style: { flex: 1 },
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", {
							style: {
								display: "inline-flex",
								alignItems: "center",
								gap: "6px"
							},
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
								className: "trove-disabled-reason",
								children: "View name"
							}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
								type: "text",
								className: "trove-input",
								"aria-label": "View name",
								value: normalizedDraft.name,
								"data-testid": "editor-name-input",
								onChange: (e) => onIntent({
									kind: "set_name",
									name: e.target.value
								})
							})]
						}),
						snapshot.dirty && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							"data-tone": "warning",
							children: "Unsaved changes"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-badge",
							"data-tone": "neutral",
							children: phase.phase
						})
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn",
						"data-testid": "editor-preview-button",
						disabled: phase.phase === "previewing",
						onClick: () => onIntent({ kind: "request_preview" }),
						children: phase.phase === "previewing" ? "Previewing…" : "Live preview"
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn trove-btn-quiet",
						"data-testid": "editor-cancel-button",
						onClick: () => onIntent({ kind: "cancel" }),
						children: "Cancel"
					})]
				})]
			}),
			!permissions.can_write_views && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: "Read-only access: in-place Save is disabled. You can preview or Save As a new copy." })
			}),
			validationErrors.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				"data-testid": "editor-validation-errors",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("ul", {
					style: {
						margin: 0,
						paddingLeft: "18px"
					},
					children: validationErrors.map((err, idx) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("li", { children: err }, idx))
				})
			}),
			phase.phase === "error" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: phase.error.message })
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h4", { children: "Data source" }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "trove-toolbar-group",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("select", {
							className: "trove-select",
							"aria-label": "Data source",
							value: viewSourceToKind(normalizedDraft.source),
							"data-testid": "editor-source-select",
							onChange: (e) => onIntent({
								kind: "change_source",
								source: sourceKindToViewSource(e.target.value)
							}),
							children: availableSources.map((src) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: src,
								children: src
							}, src))
						})
					}),
					hasSourceImpact && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-banner",
						"data-tone": "warning",
						role: "alert",
						"data-testid": "editor-source-impact",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
							"Changing source invalidated rules (predicates: ",
							invalidPredicateFields.length,
							", groups: ",
							invalidGroups.length,
							", orders: ",
							invalidOrderIndices.length,
							", fields: ",
							invalidPresentationFields.length,
							", actions: ",
							invalidActions.length,
							")."
						] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn",
							onClick: () => onIntent({ kind: "strip_invalid_for_source" }),
							children: "Strip invalidated rules"
						})]
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h4", { children: "Filters" }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "trove-disabled-reason",
						"data-testid": "editor-predicate-summary",
						children: describePredicate(normalizedDraft.query.where)
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-toolbar-group",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("select", {
								className: "trove-select",
								"aria-label": "Minimum stars",
								value: minStarsDraft,
								onChange: (e) => setMinStarsDraft(Number(e.target.value)),
								children: [
									1,
									2,
									3,
									4,
									5
								].map((n) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("option", {
									value: n,
									children: [
										"At least ",
										n,
										"★ (≥",
										n * 20,
										")"
									]
								}, n))
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn",
								onClick: () => onIntent({
									kind: "add_min_stars_filter",
									min_stars: minStarsDraft
								}),
								children: "Add min-stars filter"
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn",
								onClick: () => onIntent({ kind: "add_unrated_filter" }),
								children: "Unrated only"
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn",
								onClick: () => onIntent({
									kind: "add_media_presence_filter",
									field: "work.hasVideo",
									required: true
								}),
								children: "Has video"
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn trove-btn-quiet",
								onClick: () => onIntent({
									kind: "set_predicate",
									predicate: null
								}),
								children: "Clear filter"
							})
						]
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h4", { children: "Grouping chain" }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "trove-toolbar-group",
						children: groups.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-disabled-reason",
							children: "No grouping (flat rows)"
						}) : groups.map((grp, idx) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "trove-chip",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
									idx + 1,
									". ",
									grp
								] }),
								idx > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn trove-btn-quiet",
									"aria-label": `Move group ${grp} earlier`,
									onClick: () => onIntent({
										kind: "reorder_group",
										from_index: idx,
										to_index: idx - 1
									}),
									children: "←"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn trove-btn-quiet",
									"aria-label": `Remove group ${grp}`,
									onClick: () => onIntent({
										kind: "set_groups",
										groups: groups.filter((_, i) => i !== idx)
									}),
									children: "×"
								})
							]
						}, `${grp}-${idx}`))
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-toolbar-group",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("select", {
							className: "trove-select",
							"aria-label": "Add group field",
							value: newGroupField,
							onChange: (e) => setNewGroupField(e.target.value),
							children: availableFields.map((f) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("option", {
								value: f.key,
								children: [
									f.label,
									" (",
									f.key,
									")"
								]
							}, f.key))
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn",
							onClick: () => onIntent({
								kind: "set_groups",
								groups: [...groups, newGroupField]
							}),
							children: "Add group"
						})]
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h4", { children: "Scoped ordering" }),
					orders.map((order, idx) => {
						const desc = orderTargets.find((t) => t.order_index === idx);
						const invalidScope = invalidatedOrderIndices.includes(idx);
						const scopeLabel = order.scope.length === 0 ? "Root []" : `[${order.scope.join(" → ")}]`;
						const targetLabel = desc ? desc.sorts_group_field ? `Sorts group: ${desc.sorts_group_field}` : "Sorts rows" : "Sorts rows";
						return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "trove-banner",
							"data-tone": invalidScope ? "warning" : void 0,
							"data-testid": `editor-order-row-${idx}`,
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: scopeLabel }),
								" · ",
								targetLabel,
								" ·",
								" ",
								order.kind.kind === "field" ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
									order.kind.field,
									" (",
									order.kind.direction,
									")"
								] }) : /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
									"Random (seed: ",
									order.kind.seed,
									")"
								] }),
								invalidScope && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
									className: "trove-badge",
									"data-tone": "warning",
									children: "Invalid scope — update scope"
								})
							] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "trove-toolbar-group",
								children: [
									order.kind.kind === "field" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
										type: "button",
										className: "trove-btn",
										"data-testid": `editor-order-flip-${idx}`,
										onClick: () => onIntent({
											kind: "set_order_direction",
											index: idx,
											direction: order.kind.kind === "field" && order.kind.direction === "asc" ? "desc" : "asc"
										}),
										children: "Flip asc/desc"
									}),
									order.kind.kind === "random" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
										allowed: permissions.can_write_views,
										disabledReason: "Read-only users can Save As to re-randomize their own copy",
										variant: "primary",
										"data-testid": "editor-rerandomize-button",
										onClick: () => onIntent({
											kind: "re_randomize",
											order_index: idx,
											new_seed: null
										}),
										children: "Re-randomize"
									}),
									idx > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
										type: "button",
										className: "trove-btn trove-btn-quiet",
										onClick: () => onIntent({
											kind: "reorder_order",
											from_index: idx,
											to_index: idx - 1
										}),
										children: "↑"
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
										type: "button",
										className: "trove-btn trove-btn-quiet",
										onClick: () => onIntent({
											kind: "remove_order",
											index: idx
										}),
										children: "Remove"
									})
								]
							})]
						}, idx);
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-toolbar-group",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("select", {
								className: "trove-select",
								"aria-label": "Order field",
								value: newOrderField,
								onChange: (e) => setNewOrderField(e.target.value),
								children: availableFields.map((f) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: f.key,
									children: f.label
								}, f.key))
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("select", {
								className: "trove-select",
								"aria-label": "Order direction",
								value: newOrderDirection,
								onChange: (e) => setNewOrderDirection(e.target.value),
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: "desc",
									children: "Descending"
								}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: "asc",
									children: "Ascending"
								})]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn",
								onClick: () => onIntent({
									kind: "add_order",
									order: {
										scope: groups,
										kind: {
											kind: "field",
											field: newOrderField,
											direction: newOrderDirection
										}
									}
								}),
								children: "Add sort rule"
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: "trove-btn",
								onClick: () => onIntent({
									kind: "add_random_order",
									scope: groups,
									seed: null
								}),
								children: "Add random order"
							})
						]
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h4", { children: "Layout, fields & actions" }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "trove-toolbar-group",
						children: [
							"list",
							"gallery",
							"column"
						].map((layout) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: normalizedDraft.presentation.layout === layout ? "trove-btn trove-btn-primary" : "trove-btn",
							"aria-pressed": normalizedDraft.presentation.layout === layout,
							onClick: () => onIntent({
								kind: "set_layout",
								layout
							}),
							children: layout
						}, layout))
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "trove-chips",
						"data-testid": "editor-presentation-fields",
						children: presentationFields.map((field, idx) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "trove-chip",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: field.key }),
								idx > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn trove-btn-quiet",
									"aria-label": `Move field ${field.key} earlier`,
									onClick: () => onIntent({
										kind: "reorder_presentation_field",
										from_index: idx,
										to_index: idx - 1
									}),
									children: "←"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn trove-btn-quiet",
									"aria-label": `Remove field ${field.key}`,
									"data-testid": `editor-remove-field-${field.key}`,
									onClick: () => onIntent({
										kind: "set_presentation",
										presentation: {
											layout: normalizedDraft.presentation.layout,
											fields: presentationFields.filter((_, i) => i !== idx),
											inspector: presentationInspector
										}
									}),
									children: "×"
								})
							]
						}, `${field.key}-${idx}`))
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-toolbar-group",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("select", {
							className: "trove-select",
							"aria-label": "Add presentation field",
							value: newPresentationField,
							"data-testid": "editor-add-field-select",
							onChange: (e) => setNewPresentationField(e.target.value),
							children: availableFields.map((f) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("option", {
								value: f.key,
								children: [
									f.label,
									" (",
									f.key,
									")"
								]
							}, f.key))
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn",
							"data-testid": "editor-add-field-button",
							onClick: () => {
								const chosen = availableFields.find((f) => f.key === newPresentationField);
								if (!chosen) return;
								onIntent({
									kind: "set_presentation",
									presentation: {
										layout: normalizedDraft.presentation.layout,
										fields: [...presentationFields, {
											key: chosen.key,
											format: chosen.format
										}],
										inspector: presentationInspector
									}
								});
							},
							children: "Add field"
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "trove-toolbar-group",
						children: availableActions.map((opt) => {
							const active = actions.some((a) => a.key === opt.key);
							return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								className: active ? "trove-btn trove-btn-primary" : "trove-btn",
								"aria-pressed": active,
								onClick: () => {
									if (active) onIntent({
										kind: "set_actions",
										actions: actions.filter((a) => a.key !== opt.key)
									});
									else onIntent({
										kind: "add_action",
										action: {
											key: opt.key,
											scope: opt.scope,
											...opt.input ? { input: opt.input } : {}
										}
									});
								},
								children: active ? `✓ ${opt.label}` : `+ ${opt.label}`
							}, opt.key);
						})
					})
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				"data-testid": "editor-mount-section",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h4", { children: "Directory mount" }), normalizedDraft.mount ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "trove-disabled-reason",
							"data-testid": "editor-mount-summary",
							children: [
								"Subroot:",
								" ",
								normalizedDraft.mount.subroot.length > 0 ? normalizedDraft.mount.subroot.join("/") : "/",
								" ",
								"· ",
								normalizedDraft.mount.publish ? "Published" : "Unpublished"
							]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: permissions.can_publish_mounts,
							disabledReason: "Publishing directory mounts requires mount-publish permission",
							"data-testid": "editor-mount-publish-toggle",
							onClick: () => {
								if (!normalizedDraft.mount) return;
								onIntent({
									kind: "set_mount",
									mount: {
										...normalizedDraft.mount,
										publish: !normalizedDraft.mount.publish
									}
								});
							},
							children: normalizedDraft.mount.publish ? "Unpublish mount" : "Publish mount"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn trove-btn-quiet",
							"data-testid": "editor-clear-mount-button",
							onClick: () => onIntent({
								kind: "set_mount",
								mount: null
							}),
							children: "Remove mount"
						})
					]
				}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "trove-toolbar-group",
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-disabled-reason",
						"data-testid": "editor-mount-summary",
						children: "No directory mount configured"
					})
				})]
			}),
			preview && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-editor-section",
				"data-testid": "editor-preview-result",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("h4", { children: [
					"Isolated preview (",
					preview.total_rows,
					" rows — zero writes)"
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("ul", {
					style: {
						margin: 0,
						paddingLeft: "18px",
						fontSize: "12px"
					},
					children: (preview.rows ?? []).slice(0, 5).map((row) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("li", { children: row.title }, row.row_id))
				})]
			}),
			showMountDiffGate && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-diff-dialog",
				role: "dialog",
				"aria-label": "Directory mount diff confirmation",
				"data-testid": "mount-diff-confirmation",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: "Directory mount changes require explicit confirmation" }),
					mountDiff ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-disabled-reason",
						children: [
							"Added paths: ",
							(mountDiff.added_paths ?? []).length,
							" · Removed paths:",
							" ",
							(mountDiff.removed_paths ?? []).length,
							" · Renamed:",
							" ",
							(mountDiff.renamed_paths ?? []).length,
							" · Conflicts:",
							" ",
							(mountDiff.conflicts ?? []).length,
							mountDiff.publish_changed ? " · Publish state changed" : "",
							mountDiff.truncated ? " · Diff truncated" : ""
						]
					}), (mountDiff.conflicts ?? []).length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						role: "alert",
						className: "trove-banner",
						"data-tone": "error",
						children: ["Mount path conflicts: ", (mountDiff.conflicts ?? []).join(", ")]
					})] }) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-disabled-reason",
						children: "Run Live preview first to inspect directory path changes before confirming."
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-toolbar-group",
						children: [!mountDiff && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
							type: "button",
							className: "trove-btn",
							onClick: () => onIntent({ kind: "request_preview" }),
							children: "Preview mount diff"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
							allowed: mountDiff !== null && !snapshot.mount_changes_confirmed,
							disabledReason: snapshot.mount_changes_confirmed ? "Mount changes already confirmed" : "Preview mount diff before confirming",
							variant: "primary",
							"data-testid": "confirm-mount-changes-button",
							onClick: () => onIntent({ kind: "confirm_mount_changes" }),
							children: snapshot.mount_changes_confirmed ? "Mount changes confirmed" : "Confirm mount changes"
						})]
					})
				]
			}),
			phase.phase === "conflict" && (() => {
				const remoteVersion = normalizeItemVersion(phase.resolution.remote_version);
				const normalizedRemote = normalizeViewSpec(phase.resolution.current_remote.spec);
				const normalizedLocal = normalizeViewSpec(phase.resolution.local_draft);
				return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-conflict-panel",
					role: "alertdialog",
					"aria-label": "Optimistic concurrency conflict",
					"data-testid": "editor-conflict-panel",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: "Save conflict — this view was modified elsewhere" }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "trove-disabled-reason",
							"data-testid": "conflict-remote-version",
							children: [
								"Remote version:",
								" ",
								remoteVersion.length > 0 ? remoteVersion.map((entry) => `${entry.peer_id}@${entry.counter}`).join(", ") : "unknown"
							]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "trove-conflict-compare",
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "trove-conflict-column",
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: "Remote version" }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: ["Name: ", normalizedRemote.name] }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: ["Layout: ", normalizedRemote.presentation.layout] }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: ["Groups: ", normalizedRemote.query.groups.join(", ") || "None"] })
								]
							}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "trove-conflict-column",
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", { children: "Your local draft" }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: ["Name: ", normalizedLocal.name] }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: ["Layout: ", normalizedLocal.presentation.layout] }),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: ["Groups: ", normalizedLocal.query.groups.join(", ") || "None"] })
								]
							})]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "trove-toolbar-group",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn trove-btn-primary",
									"data-testid": "conflict-rebase-local-button",
									onClick: () => {
										onConflictRebase?.(remoteVersion, phase.resolution.local_draft);
										onIntent({
											kind: "resolve_conflict_rebase_retry",
											command_id: createCommandId(),
											resolved_spec: phase.resolution.local_draft
										});
									},
									children: "Rebase my draft & retry Save"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn",
									"data-testid": "conflict-keep-remote-button",
									onClick: () => {
										onConflictRebase?.(remoteVersion, phase.resolution.current_remote.spec);
										onIntent({
											kind: "resolve_conflict_rebase_retry",
											command_id: createCommandId(),
											resolved_spec: phase.resolution.current_remote.spec
										});
									},
									children: "Keep remote version"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
									type: "button",
									className: "trove-btn",
									"data-testid": "conflict-save-as-button",
									onClick: () => onIntent({
										kind: "save_as",
										new_name: saveAsName
									}),
									children: "Save As independent copy"
								})
							]
						})
					]
				});
			})(),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("footer", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
						type: "text",
						className: "trove-input",
						"aria-label": "Save As name",
						value: saveAsName,
						"data-testid": "editor-save-as-input",
						onChange: (e) => setSaveAsName(e.target.value)
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: "trove-btn",
						"data-testid": "editor-save-as-button",
						onClick: () => onIntent({
							kind: "save_as",
							new_name: saveAsName
						}),
						children: "Save As"
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
					allowed: canSave,
					disabledReason: saveBlockedReason,
					variant: "primary",
					showReasonInline: !canSave,
					"data-testid": "editor-save-button",
					onClick: () => onIntent({
						kind: "save",
						command_id: createCommandId()
					}),
					children: phase.phase === "saving" ? "Saving…" : "Save"
				})]
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/JobsActivityPanel.tsx
function mapStageMeter(meter) {
	return {
		phase: meter.phase,
		unit: meter.unit,
		stageInstance: meter.stage_instance,
		completed: meter.completed,
		total: meter.total ?? null,
		totalKind: meter.total_kind,
		percent: meter.percent ?? null,
		ratePerSec: meter.rate_per_sec ?? null,
		etaSeconds: meter.eta_seconds ?? null,
		...meter.eta_kind !== void 0 ? { etaKind: meter.eta_kind } : {},
		etaBasis: meter.eta_basis,
		waitingReason: meter.waiting_reason,
		bytesRetried: meter.bytes_retried
	};
}
function mapJobTarget(target) {
	return {
		targetKey: target.target_key,
		name: target.name,
		mediaKind: target.media_kind,
		directory: target.directory,
		...target.status !== void 0 ? { status: target.status } : {},
		phase: target.phase,
		unit: target.unit,
		completed: target.completed,
		total: target.total ?? null,
		totalKind: target.total_kind,
		percent: target.percent ?? null,
		ratePerSec: target.rate_per_sec ?? null,
		etaSeconds: target.eta_seconds ?? null,
		...target.eta_kind !== void 0 ? { etaKind: target.eta_kind } : {},
		etaBasis: target.eta_basis,
		waitingReason: target.waiting_reason,
		bytesRetried: target.bytes_retried,
		sealed: target.sealed,
		projected: target.projected,
		excluded: target.excluded,
		isStale: target.observation_stale,
		...target.awaiting_durable_reconcile !== void 0 ? { awaitingDurableReconcile: target.awaiting_durable_reconcile } : {},
		failureLabel: target.failure_label ?? null,
		stageMeters: target.stage_meters.map(mapStageMeter)
	};
}
function resolveJobActionFlag(primary, alias) {
	return alias !== void 0 ? primary && alias : primary;
}
/**
* Pure projection from Rust `JobRowState` to `@trove/components` `ProgressSnapshot`.
* Performs ZERO rate or ETA calculation in JS.
*/
function jobRowToProgressSnapshot(job, canControlJobs = true, controlDisabledReason) {
	const targets = Object.values(job.targets).map(mapJobTarget);
	const primaryUnit = job.progress.stage_meters[0]?.unit ?? "bytes";
	const itemsStage = job.progress.stage_meters.find((m) => m.unit === "items");
	const supportsPause = resolveJobActionFlag(job.supports_pause, job.can_pause);
	const supportsResume = resolveJobActionFlag(job.supports_resume, job.can_resume);
	const supportsCancel = resolveJobActionFlag(job.supports_cancel, job.can_cancel);
	const supportsRetry = resolveJobActionFlag(job.supports_retry, job.can_retry);
	return {
		id: job.run_command_id,
		name: job.name,
		providerId: job.provider_id,
		...job.origin ? { origin: job.origin } : {},
		state: job.progress.state,
		phase: job.progress.phase,
		unit: primaryUnit,
		completed: job.progress.completed,
		total: job.progress.total ?? null,
		totalKind: job.progress.total_kind,
		displayPercent: job.progress.display_percent ?? null,
		exactPercent: job.progress.exact_percent ?? null,
		ratePerSec: job.progress.rate_per_sec ?? null,
		itemsPerSec: itemsStage?.rate_per_sec ?? null,
		etaSeconds: job.progress.eta_seconds ?? null,
		...job.progress.eta_kind !== void 0 ? { etaKind: job.progress.eta_kind } : {},
		etaBasis: job.progress.eta_basis,
		...job.progress.observation_status !== void 0 ? { observationStatus: job.progress.observation_status } : {},
		waitingReason: job.progress.waiting_reason,
		isStale: job.progress.observation_stale,
		bytesRetried: job.progress.bytes_retried,
		targetsKnown: job.progress.targets_known,
		targetsDone: job.progress.targets_done,
		targetsFinal: job.progress.targets_final,
		stageMeters: job.progress.stage_meters.map(mapStageMeter),
		targets,
		hasMoreTargets: job.has_more_targets,
		errorId: job.error_id ?? null,
		capabilities: {
			canPause: canControlJobs && supportsPause,
			canResume: canControlJobs && supportsResume,
			canCancel: canControlJobs && supportsCancel,
			canRetry: canControlJobs && supportsRetry,
			canViewBatch: true,
			disabledReasons: {
				pause: !canControlJobs ? controlDisabledReason ?? "Job controls disabled" : "Pause unsupported for this job",
				resume: !canControlJobs ? controlDisabledReason ?? "Job controls disabled" : "Resume unsupported for this job",
				cancel: !canControlJobs ? controlDisabledReason ?? "Job controls disabled" : "Cancel unsupported for this job",
				retry: !canControlJobs ? controlDisabledReason ?? "Job controls disabled" : "Retry unsupported for this job"
			}
		}
	};
}
function resolveDistinctFileCount$1(batch) {
	return batch.has_authoritative_summary ? Math.max(batch.imported_file_total, batch.imported_file_ids.length) : batch.imported_file_ids.length;
}
function resolveDistinctWorkCount$1(batch) {
	return batch.has_authoritative_summary ? Math.max(batch.imported_work_total, batch.imported_work_ids.length) : batch.imported_work_ids.length;
}
function ViewThisBatchCard({ batch, onIntent, onOpenBatchWorks }) {
	const distinctFiles = resolveDistinctFileCount$1(batch);
	const distinctWorks = resolveDistinctWorkCount$1(batch);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: "trove-batch-summary",
		"aria-label": "View this batch summary",
		"data-testid": "view-this-batch-panel",
		"data-batch-status": batch.status,
		"data-batch-coverage": batch.coverage,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-toolbar-group",
				style: { justifyContent: "space-between" },
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("strong", { children: ["Batch results · ", batch.run_command_id] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-badge",
						"data-testid": "batch-status-badge",
						"data-tone": batch.status === "ready" ? "success" : batch.status === "results_expired" || batch.status === "missing_mapping" ? "error" : batch.status === "sync_lag" || batch.status === "unowned" ? "warning" : "neutral",
						children: batch.status
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn trove-btn-quiet",
					"aria-label": "Close batch summary",
					onClick: () => onIntent({ kind: "close_view_this_batch" }),
					children: "×"
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-batch-counts",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-files-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Imported Files (distinct)"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: distinctFiles
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-works-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Imported Works (distinct)"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: distinctWorks
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-processed-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Processed"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.processed_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-confirmed-skips-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Confirmed skipped"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.confirmed_skip_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-skipped-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Skipped"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.skipped_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-quarantined-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Quarantined"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.quarantined_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-failed-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Failed"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.failed_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-unchanged-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Unchanged"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.unchanged_count
						})]
					})
				]
			}),
			batch.status === "sync_lag" && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "batch-sync-lag-notice",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"SyncLag: ",
					batch.sync_lag_file_ids.length,
					" imported file(s) have not arrived in your local replica yet. Task completion and local visibility are tracked separately."
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					"data-testid": "batch-recheck-sync-button",
					onClick: () => onIntent({ kind: "recheck_batch_local_visibility" }),
					children: "Recheck local sync"
				})]
			}),
			batch.status === "results_expired" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				"data-testid": "batch-results-expired-notice",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"ResultsExpired (",
					batch.coverage,
					"): Receipt records for this job are no longer retained on the execution node. Trove will not guess batch members from recent import dates."
				] })
			}),
			batch.status === "unowned" && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "batch-unowned-notice",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"Unowned: ",
					batch.unowned_file_ids.length,
					" projected file(s) are visible locally but not yet linked to any Work."
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					onClick: () => onIntent({ kind: "recheck_batch_local_visibility" }),
					children: "Recheck Works"
				})]
			}),
			batch.status === "missing_mapping" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"MissingMapping: ",
					batch.missing_mapping_targets.length,
					" target(s) succeeded without a durable file mapping."
				] })
			}),
			batch.status === "empty" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-disabled-reason",
				"data-testid": "batch-empty-notice",
				children: "No new or updated projected files were imported in this batch."
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-toolbar-group",
				children: [batch.status === "ready" && onOpenBatchWorks && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
					type: "button",
					className: "trove-btn trove-btn-primary",
					"data-testid": "batch-open-works-button",
					onClick: () => onOpenBatchWorks(batch.imported_work_ids, batch.imported_file_ids, batch),
					children: [
						"Open ",
						distinctWorks,
						" imported ",
						distinctWorks === 1 ? "Work" : "Works"
					]
				}), batch.has_more && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					onClick: () => onIntent({ kind: "load_next_batch_results_page" }),
					children: "Load more results"
				})]
			})
		]
	});
}
function JobsActivityPanel(props) {
	const { onIntent, connection, onOpenBatchWorks, onRetryJob, onPauseJob, onResumeJob, onCancelJob, onViewJobBatch, canControlJobs = true, controlDisabledReason, compact = false, className } = props;
	const snapshot = useSnapshotInput(props);
	if (snapshot.availability?.available === false) {
		const unavailableReason = snapshot.availability.message ?? snapshot.last_error?.message ?? "Management activity is unavailable in the current mode.";
		const reasonCode = snapshot.availability.reason_code ?? "backend_unavailable";
		const unavailableBadge = reasonCode === "unauthorized" || connection?.phase === "unauthorized" ? "Unauthorized" : reasonCode === "disconnected" || connection?.phase === "offline" ? "Offline" : "Unavailable";
		return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
			className: className ? `trove-panel ${className}` : "trove-panel",
			"aria-label": "Import jobs and activity",
			"data-testid": "jobs-activity-unavailable",
			"data-activity-available": "false",
			"data-unavailable-reason-code": reasonCode,
			children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", {
						className: "trove-panel-title",
						children: "Activity"
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: unavailableBadge })]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					disabled: true,
					"aria-disabled": "true",
					"data-testid": "activity-refresh-button",
					title: unavailableReason,
					children: "Refresh"
				})]
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-empty-state",
				role: "status",
				"data-testid": "activity-unavailable-notice",
				children: unavailableReason
			})]
		});
	}
	const hasStaleObservation = snapshot.jobs.some((job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected");
	const connectionDisconnected = connection !== null && connection !== void 0 && connection.phase !== "connected" && connection.phase !== "connecting";
	const activeStatusFilter = snapshot.status_filter ?? null;
	const activeProviderFilter = snapshot.provider_filter ?? null;
	const activeOriginFilter = snapshot.origin_filter ?? null;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: className ? `trove-panel ${className}` : "trove-panel",
		"aria-label": "Import jobs and activity",
		"data-testid": "jobs-activity-panel",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", {
							className: "trove-panel-title",
							children: "Activity"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "trove-badge",
							"data-tone": snapshot.badge.has_error ? "error" : "accent",
							children: [snapshot.badge.active_count, " active"]
						}),
						connection && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: connectionPhaseToStatus(connection.phase) })
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					disabled: snapshot.loading,
					onClick: () => onIntent({
						kind: "load_jobs",
						status_filter: activeStatusFilter,
						provider_filter: activeProviderFilter,
						origin_filter: activeOriginFilter,
						reset: true
					}),
					children: snapshot.loading ? "Refreshing…" : "Refresh"
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-toolbar-group",
				role: "toolbar",
				"aria-label": "Filter jobs",
				"data-testid": "activity-filter-bar",
				children: [
					{
						id: "all",
						label: "All",
						status: null,
						origin: null
					},
					{
						id: "capture",
						label: "Captures",
						status: null,
						origin: "capture"
					},
					{
						id: "subscription",
						label: "Subscriptions",
						status: null,
						origin: "subscription"
					},
					{
						id: "running",
						label: "Running",
						status: "running",
						origin: null
					},
					{
						id: "failed",
						label: "Failed",
						status: "failed",
						origin: null
					}
				].map((preset) => {
					const isSelected = activeStatusFilter === preset.status && activeOriginFilter === preset.origin;
					return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						className: isSelected ? "trove-btn trove-btn-primary" : "trove-btn trove-btn-quiet",
						"aria-pressed": isSelected,
						"data-testid": `activity-filter-${preset.id}`,
						onClick: () => onIntent({
							kind: "load_jobs",
							status_filter: preset.status,
							provider_filter: activeProviderFilter,
							origin_filter: preset.origin,
							reset: true
						}),
						children: preset.label
					}, preset.id);
				})
			}),
			(hasStaleObservation || connectionDisconnected) && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "activity-disconnect-banner",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: "Live job observation is disconnected or stale — ETA countdowns are paused until fresh samples arrive." })
			}),
			snapshot.last_error && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: snapshot.last_error.message }), snapshot.last_error.error_id && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
					className: "trove-error-id",
					children: snapshot.last_error.error_id
				})]
			}),
			snapshot.view_this_batch && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ViewThisBatchCard, {
				batch: snapshot.view_this_batch,
				onIntent,
				...onOpenBatchWorks ? { onOpenBatchWorks } : {}
			}),
			snapshot.jobs.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
				kind: "empty",
				title: "No jobs yet",
				description: "Import jobs and subscription runs for this workspace appear here."
			}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				style: {
					display: "flex",
					flexDirection: "column",
					gap: "8px"
				},
				children: snapshot.jobs.map((job) => {
					const supportsPause = resolveJobActionFlag(job.supports_pause, job.can_pause);
					const supportsResume = resolveJobActionFlag(job.supports_resume, job.can_resume);
					const supportsCancel = resolveJobActionFlag(job.supports_cancel, job.can_cancel);
					const supportsRetry = resolveJobActionFlag(job.supports_retry, job.can_retry);
					return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ProgressRow, {
						snapshot: jobRowToProgressSnapshot(job, canControlJobs, controlDisabledReason),
						expanded: job.expanded,
						compact,
						onToggleExpand: (expanded) => onIntent({
							kind: "set_job_expanded",
							run_command_id: job.run_command_id,
							expanded
						}),
						onLoadMoreTargets: () => onIntent({
							kind: "load_more_targets",
							run_command_id: job.run_command_id
						}),
						...supportsPause ? { onPause: () => onPauseJob ? onPauseJob(job) : onIntent({
							kind: "pause_job",
							run_command_id: job.run_command_id
						}) } : {},
						...supportsResume ? { onResume: () => onResumeJob ? onResumeJob(job) : onIntent({
							kind: "resume_job",
							run_command_id: job.run_command_id
						}) } : {},
						...supportsCancel ? { onCancel: () => onCancelJob ? onCancelJob(job) : onIntent({
							kind: "cancel_job",
							run_command_id: job.run_command_id
						}) } : {},
						...supportsRetry ? { onRetry: () => onRetryJob ? onRetryJob(job) : onIntent({
							kind: "retry_job",
							run_command_id: job.run_command_id
						}) } : {},
						onViewBatch: () => onViewJobBatch ? onViewJobBatch(job) : onIntent({
							kind: "open_view_this_batch",
							run_command_id: job.run_command_id
						})
					}, `${job.node_id}::${job.workspace_id}::${job.namespace}::${job.run_command_id}`);
				})
			}),
			snapshot.has_more && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				"data-testid": "activity-load-more-jobs",
				onClick: () => onIntent({
					kind: "load_jobs",
					status_filter: activeStatusFilter,
					provider_filter: activeProviderFilter,
					origin_filter: activeOriginFilter,
					reset: false
				}),
				children: "Load more jobs"
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/packages/panels/src/RatingWorkspacePanel.tsx
function isStoreAdapter(value) {
	return typeof value === "object" && value !== null && "getSnapshot" in value && "subscribe" in value && typeof value.getSnapshot === "function" && typeof value.subscribe === "function";
}
function toSnapshotProps(value) {
	return isStoreAdapter(value) ? { store: value } : { snapshot: value };
}
function latestSyncStatus$1(connection) {
	if (!connection) return void 0;
	const commits = Object.values(connection.sync_commits);
	if (commits.length > 0) {
		commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
		const newest = commits[0];
		if (newest) return syncCommitStateToStatus(newest.state.state);
	}
	return connectionPhaseToStatus(connection.phase);
}
const FILTER_OPTIONS$1 = [
	{
		id: "all",
		label: "All"
	},
	{
		id: "unrated",
		label: "Unrated"
	},
	{
		id: "rated",
		label: "Rated"
	},
	{
		id: "min_4_stars",
		label: "4★+"
	}
];
/**
* Composed rating-focused workspace shared directly between Web (`apps/web`)
* and Chrome Extension SidePanel. Strictly snapshot-driven with zero WASM imports.
*/
function RatingWorkspacePanel({ view, inspector, actions, activity, connection = null, editor = null, onViewIntent, onInspectorIntent, onActionIntent, onActivityIntent, onEditorIntent, activeRatingFilter = "all", onRatingFilterChange, onRateWork, onClearWorkRating, onOpenMedia, onOpenMember, onReloadConflict, onOpenBatchWorks, onRetryJob, onOpenViewEditor, canWriteRating = true, writeDisabledReason, canControlJobs = true, controlDisabledReason, toolbarActions, onRunToolbarAction, compact = false, defaultShowActivity = true, className }) {
	const [showActivity, setShowActivity] = (0, import_react.useState)(defaultShowActivity);
	const connectionSnapshot = useSnapshotInput(connection === null ? { snapshot: null } : toSnapshotProps(connection));
	const activitySnapshot = useSnapshotInput(toSnapshotProps(activity));
	const syncStatus = latestSyncStatus$1(connectionSnapshot);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: className ? `trove-panel ${className}` : "trove-panel",
		"data-testid": "rating-workspace-panel",
		"data-compact": compact ? "true" : "false",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
					className: "trove-toolbar-group",
					role: "tablist",
					"aria-label": "Rating filter",
					children: FILTER_OPTIONS$1.map((opt) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
						type: "button",
						role: "tab",
						"aria-selected": activeRatingFilter === opt.id,
						className: activeRatingFilter === opt.id ? "trove-btn trove-btn-primary" : "trove-btn",
						"data-rating-filter": opt.id,
						onClick: () => onRatingFilterChange?.(opt.id),
						children: opt.label
					}, opt.id))
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [
						connectionSnapshot && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: connectionPhaseToStatus(connectionSnapshot.phase) }),
						!canWriteRating && writeDisabledReason && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-disabled-reason",
							"data-testid": "workspace-readonly-reason",
							children: writeDisabledReason
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
							type: "button",
							className: "trove-btn",
							"aria-expanded": showActivity,
							"data-testid": "workspace-toggle-activity",
							onClick: () => setShowActivity((prev) => !prev),
							children: [
								"Jobs (",
								activitySnapshot.badge.active_count,
								")"
							]
						})
					]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(ActionBarPanel, {
				...toSnapshotProps(actions),
				onIntent: onActionIntent,
				...toolbarActions ? { actions: toolbarActions } : {},
				...onRunToolbarAction ? { onRunAction: onRunToolbarAction } : {},
				...onReloadConflict ? { onReloadConflict } : {},
				...syncStatus ? { syncStatus } : {}
			}),
			editor && onEditorIntent && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ViewEditorPanel, {
				...toSnapshotProps(editor),
				onIntent: onEditorIntent
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-rating-workspace",
				"data-compact": compact ? "true" : "false",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(ViewBrowserPanel, {
					...toSnapshotProps(view),
					onIntent: onViewIntent,
					canRate: canWriteRating,
					...writeDisabledReason !== void 0 ? { rateDisabledReason: writeDisabledReason } : {},
					onRateRow: (row, stars) => {
						if (row.work_id) onRateWork?.(row.work_id, stars);
					},
					onClearRowRating: (row) => {
						if (row.work_id) onClearWorkRating?.(row.work_id);
					},
					...onOpenMedia ? { onOpenMedia } : {},
					...onOpenViewEditor ? { onOpenViewEditor } : {}
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(InspectorPanel, {
					...toSnapshotProps(inspector),
					onIntent: onInspectorIntent,
					...onRateWork ? { onRateWork } : {},
					...onClearWorkRating ? { onClearWorkRating } : {},
					...onOpenMember ? { onOpenMember } : {},
					canWriteRating,
					...writeDisabledReason !== void 0 ? { writeDisabledReason } : {}
				})]
			}),
			showActivity && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(JobsActivityPanel, {
				snapshot: activitySnapshot,
				onIntent: onActivityIntent,
				connection: connectionSnapshot,
				...onOpenBatchWorks ? { onOpenBatchWorks } : {},
				...onRetryJob ? { onRetryJob } : {},
				canControlJobs,
				...controlDisabledReason !== void 0 ? { controlDisabledReason } : {},
				compact
			})
		]
	});
}
//#endregion
//#region .worktrees/trove-jobs-newest-title/browser-helper/extension/panel-app.tsx
const FILTER_OPTIONS = [
	{
		id: "all",
		label: "All"
	},
	{
		id: "unrated",
		label: "Unrated"
	},
	{
		id: "rated",
		label: "Rated"
	},
	{
		id: "min_4_stars",
		label: "4★+"
	}
];
function latestSyncStatus(connection) {
	if (!connection) return void 0;
	const commits = Object.values(connection.sync_commits ?? {});
	if (commits.length > 0) {
		commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
		const newest = commits[0];
		if (newest) return syncCommitStateToStatus(newest.state.state);
	}
	return connectionPhaseToStatus(connection.phase);
}
function resolveDistinctFileCount(batch) {
	return batch.has_authoritative_summary ? Math.max(batch.imported_file_total, batch.imported_file_ids.length) : batch.imported_file_ids.length;
}
function resolveDistinctWorkCount(batch) {
	return batch.has_authoritative_summary ? Math.max(batch.imported_work_total, batch.imported_work_ids.length) : batch.imported_work_ids.length;
}
function jobIdentityPayload(job) {
	return {
		node_id: job.node_id,
		workspace_id: job.workspace_id,
		namespace: job.namespace,
		run_command_id: job.run_command_id
	};
}
function ExtensionBatchSummaryCard({ batch, canViewJobResults, jobResultsDisabledReason, onRecheck, onClose, onOpenBatchWorks }) {
	const distinctFiles = resolveDistinctFileCount(batch);
	const distinctWorks = resolveDistinctWorkCount(batch);
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: "trove-batch-summary",
		"aria-label": "View this batch summary",
		"data-testid": "view-this-batch-panel",
		"data-batch-status": batch.status,
		"data-batch-coverage": batch.coverage,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-toolbar-group",
				style: { justifyContent: "space-between" },
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("strong", { children: ["Batch results · ", batch.run_command_id] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
						className: "trove-badge",
						"data-testid": "batch-status-badge",
						"data-tone": batch.status === "ready" ? "success" : batch.status === "results_expired" || batch.status === "missing_mapping" ? "error" : batch.status === "sync_lag" || batch.status === "unowned" ? "warning" : "neutral",
						children: batch.status
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn trove-btn-quiet",
					"aria-label": "Close batch summary",
					onClick: onClose,
					children: "×"
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-batch-counts",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-files-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Imported Files (distinct)"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: distinctFiles
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-works-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Imported Works (distinct)"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: distinctWorks
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-processed-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Processed"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.processed_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-confirmed-skips-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Confirmed skipped"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.confirmed_skip_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-skipped-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Skipped"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.skipped_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-quarantined-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Quarantined"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.quarantined_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-failed-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Failed"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.failed_count
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-batch-stat",
						"data-testid": "batch-unchanged-count",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-label",
							children: "Unchanged"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "trove-batch-stat-value",
							children: batch.unchanged_count
						})]
					})
				]
			}),
			batch.status === "sync_lag" && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "batch-sync-lag-notice",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"SyncLag: ",
					batch.sync_lag_file_ids.length,
					" imported file(s) have not arrived in your local replica yet. Task completion and local visibility are tracked separately."
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
					allowed: canViewJobResults,
					disabledReason: jobResultsDisabledReason ?? "Batch results via Native Messaging requires a host version supporting job_results",
					"data-testid": "batch-recheck-sync-button",
					onClick: onRecheck,
					children: "Recheck local sync"
				})]
			}),
			batch.status === "results_expired" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				"data-testid": "batch-results-expired-notice",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"ResultsExpired (",
					batch.coverage,
					"): Receipt records for this job are no longer retained on the execution node. Trove will not guess batch members from recent import dates."
				] })
			}),
			batch.status === "unowned" && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "batch-unowned-notice",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"Unowned: ",
					batch.unowned_file_ids.length,
					" projected file(s) are visible locally but not yet linked to any Work."
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CapabilityButton, {
					allowed: canViewJobResults,
					disabledReason: jobResultsDisabledReason ?? "Batch results via Native Messaging requires a host version supporting job_results",
					onClick: onRecheck,
					children: "Recheck Works"
				})]
			}),
			batch.status === "missing_mapping" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"MissingMapping: ",
					batch.missing_mapping_targets.length,
					" target(s) succeeded without a durable file mapping."
				] })
			}),
			batch.status === "empty" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-disabled-reason",
				"data-testid": "batch-empty-notice",
				children: "No new or updated projected files were imported in this batch."
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-toolbar-group",
				children: batch.status === "ready" && onOpenBatchWorks && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
					type: "button",
					className: "trove-btn trove-btn-primary",
					"data-testid": "batch-open-works-button",
					onClick: () => onOpenBatchWorks(batch.imported_work_ids, batch.imported_file_ids, batch),
					children: [
						"Open ",
						distinctWorks,
						" imported ",
						distinctWorks === 1 ? "Work" : "Works"
					]
				})
			})
		]
	});
}
function isActiveJobRow(job) {
	const s = job.progress.state;
	return s === "running" || s === "pending" || s === "draining" || s === "paused";
}
function matchesExtensionActivityFilter(job, filter) {
	if (filter === "all") return true;
	if (filter === "active") return isActiveJobRow(job);
	if (filter === "failed") return job.progress.state === "failed";
	return job.origin === filter;
}
function ExtensionJobsActivityPanel({ bridge, compact = true, onOpenBatchWorks }) {
	const snapshot = useSnapshotStore(bridge.stores.activity);
	const connection = useSnapshotStore(bridge.stores.connection);
	const meta = useSnapshotStore(bridge.stores.meta);
	const [filter, setFilter] = (0, import_react.useState)("all");
	const canControlJobs = meta.capabilities.canControlJobs;
	const controlDisabledReason = meta.capabilities.controlDisabledReason;
	const canViewJobResults = meta.capabilities.canViewJobResults;
	const jobResultsDisabledReason = meta.capabilities.jobResultsDisabledReason;
	const hasStaleObservation = snapshot.jobs.some((job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected");
	const connectionDisconnected = connection !== null && connection !== void 0 && connection.phase !== "connected" && connection.phase !== "connecting";
	const filterCounts = {
		all: snapshot.jobs.length,
		active: snapshot.jobs.filter(isActiveJobRow).length,
		capture: snapshot.jobs.filter((job) => job.origin === "capture").length,
		subscription: snapshot.jobs.filter((job) => job.origin === "subscription").length,
		failed: snapshot.jobs.filter((job) => job.progress.state === "failed").length
	};
	const visibleJobs = snapshot.jobs.filter((job) => matchesExtensionActivityFilter(job, filter));
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("section", {
		className: "trove-panel",
		"aria-label": "Import jobs and activity",
		"data-testid": "jobs-activity-panel",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
				className: "trove-panel-toolbar",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "trove-toolbar-group",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h2", {
							className: "trove-panel-title",
							children: "Activity"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
							className: "trove-badge",
							"data-tone": snapshot.badge.has_error ? "error" : "accent",
							children: [snapshot.badge.active_count, " active"]
						}),
						connection && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: connectionPhaseToStatus(connection.phase) })
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					disabled: snapshot.loading,
					onClick: () => {
						bridge.handleActivityIntent({
							kind: "load_jobs",
							status_filter: null,
							provider_filter: null,
							reset: true
						});
					},
					children: snapshot.loading ? "Refreshing…" : "Refresh"
				})]
			}),
			(hasStaleObservation || connectionDisconnected) && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "activity-disconnect-banner",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: "Live job observation is disconnected or stale — ETA countdowns are paused until fresh samples arrive." })
			}),
			snapshot.last_error && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "error",
				role: "alert",
				"data-testid": "activity-error-banner",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: snapshot.last_error.message }), snapshot.last_error.error_id && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
					className: "trove-error-id",
					children: snapshot.last_error.error_id
				})]
			}),
			snapshot.view_this_batch && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ExtensionBatchSummaryCard, {
				batch: snapshot.view_this_batch,
				canViewJobResults,
				jobResultsDisabledReason,
				onRecheck: () => {
					bridge.handleActivityIntent({ kind: "recheck_batch_local_visibility" });
				},
				onClose: () => {
					bridge.handleActivityIntent({ kind: "close_view_this_batch" });
				},
				onOpenBatchWorks: (workIds, fileIds, batch) => {
					bridge.openBatchWorks(workIds, fileIds, batch);
					onOpenBatchWorks?.(workIds, fileIds, batch);
				}
			}),
			snapshot.jobs.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-toolbar-group",
				role: "toolbar",
				"aria-label": "Filter extension jobs",
				"data-testid": "ext-activity-filter-bar",
				children: [
					{
						id: "all",
						label: "All"
					},
					{
						id: "active",
						label: "Active"
					},
					{
						id: "capture",
						label: "Captures"
					},
					{
						id: "subscription",
						label: "Subscriptions"
					},
					{
						id: "failed",
						label: "Failed"
					}
				].map((option) => {
					const selected = filter === option.id;
					const count = filterCounts[option.id];
					return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
						type: "button",
						className: selected ? "trove-btn trove-btn-primary" : "trove-btn trove-btn-quiet",
						"aria-pressed": selected,
						"data-testid": `ext-activity-filter-${option.id}`,
						onClick: () => setFilter(option.id),
						children: [
							option.label,
							" (",
							count,
							")"
						]
					}, option.id);
				})
			}),
			snapshot.jobs.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)(EmptyState, {
				kind: "empty",
				title: "No jobs yet",
				description: "Import jobs and subscription runs for this workspace appear here."
			}) : visibleJobs.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-empty-state",
				"data-testid": "ext-activity-filter-empty",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", { children: "No jobs match this filter." }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					"data-testid": "ext-activity-filter-reset",
					onClick: () => setFilter("all"),
					children: "Show all jobs"
				})]
			}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				style: {
					display: "flex",
					flexDirection: "column",
					gap: "8px"
				},
				children: visibleJobs.map((job) => {
					const identity = jobIdentityPayload(job);
					const rowKey = formatJobIdentityKey(identity);
					const baseSnap = jobRowToProgressSnapshot(job, canControlJobs, controlDisabledReason);
					const progressSnap = {
						...baseSnap,
						capabilities: {
							...baseSnap.capabilities,
							canViewBatch: canViewJobResults,
							disabledReasons: {
								...baseSnap.capabilities?.disabledReasons,
								viewBatch: jobResultsDisabledReason ?? "Batch results via Native Messaging requires a host version supporting job_results"
							}
						}
					};
					return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						"data-testid": "ext-job-item",
						"data-node-id": job.node_id,
						"data-workspace-id": job.workspace_id,
						"data-namespace": job.namespace,
						"data-run-command-id": job.run_command_id,
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ProgressRow, {
							snapshot: progressSnap,
							expanded: job.expanded,
							compact,
							onToggleExpand: (expanded) => {
								bridge.handleActivityIntent({
									kind: "set_job_expanded",
									...identity,
									expanded
								});
							},
							onLoadMoreTargets: () => {
								bridge.handleActivityIntent({
									kind: "load_more_targets",
									...identity
								});
							},
							...job.supports_pause && (job.can_pause ?? true) ? { onPause: () => {
								bridge.handleActivityIntent({
									kind: "pause_job",
									...identity
								});
							} } : {},
							...job.supports_resume && (job.can_resume ?? true) ? { onResume: () => {
								bridge.handleActivityIntent({
									kind: "resume_job",
									...identity
								});
							} } : {},
							...job.supports_cancel && (job.can_cancel ?? true) ? { onCancel: () => {
								bridge.handleActivityIntent({
									kind: "cancel_job",
									...identity
								});
							} } : {},
							...job.supports_retry && (job.can_retry ?? true) ? { onRetry: () => {
								bridge.handleActivityIntent({
									kind: "retry_job",
									...identity
								});
							} } : {},
							onViewBatch: () => {
								bridge.handleActivityIntent({
									kind: "open_view_this_batch",
									...identity
								});
							}
						})
					}, rowKey);
				})
			}),
			snapshot.has_more && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				"data-testid": "activity-load-more-jobs",
				onClick: () => {
					bridge.handleActivityIntent({
						kind: "load_jobs",
						status_filter: null,
						provider_filter: null,
						reset: false
					});
				},
				children: "Load more jobs"
			})
		]
	});
}
function PopupConnectionStatus({ bridge }) {
	const connection = useSnapshotStore(bridge.stores.connection);
	const hasStale = useSnapshotStore(bridge.stores.activity).jobs.some((job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected");
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
		className: "trove-ext-conn-strip",
		"data-testid": "ext-connection-status",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: connectionPhaseToStatus(connection.phase) }), hasStale && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
			className: "trove-badge",
			"data-tone": "warning",
			"data-testid": "ext-stale-indicator",
			role: "status",
			children: "Stale"
		})]
	});
}
function PopupSharedJobsPanel({ bridge, compact = true, onOpenBatchWorks }) {
	const connection = useSnapshotStore(bridge.stores.connection);
	const activity = useSnapshotStore(bridge.stores.activity);
	const needsResync = connection.phase !== "connected" || activity.jobs.some((j) => j.progress.observation_stale) || connection.reconciling_commands.length > 0;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "trove-ext-shared-jobs",
		"data-density": "compact",
		"data-testid": "ext-popup-jobs-root",
		children: [needsResync && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
			className: "trove-banner",
			"data-tone": "warning",
			role: "status",
			"data-testid": "ext-resync-banner",
			children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: connection.reconciling_commands.length > 0 ? `${connection.reconciling_commands.length} command(s) awaiting receipt reconciliation.` : "Native connection interrupted — live ETAs paused until full snapshot resync." }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
				type: "button",
				className: "trove-btn",
				"data-testid": "ext-resync-button",
				onClick: () => {
					bridge.resync({ reconnect: true });
				},
				children: "Resync"
			})]
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ExtensionJobsActivityPanel, {
			bridge,
			compact,
			...onOpenBatchWorks ? { onOpenBatchWorks } : {}
		})]
	});
}
function SidePanelWorkspace({ bridge }) {
	const meta = useSnapshotStore(bridge.stores.meta);
	const connection = useSnapshotStore(bridge.stores.connection);
	const activity = useSnapshotStore(bridge.stores.activity);
	const [showActivity, setShowActivity] = (0, import_react.useState)(true);
	const syncStatus = latestSyncStatus(connection);
	const canQueryLibrary = meta.capabilities.canQueryLibrary;
	const libraryDisabledReason = meta.capabilities.libraryDisabledReason;
	const canWriteRating = meta.capabilities.canWriteRating;
	const writeDisabledReason = meta.capabilities.writeDisabledReason;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "trove-ext-sidepanel-workspace",
		"data-density": "compact",
		"data-testid": "ext-sidepanel-workspace-root",
		children: [
			meta.batchFilterRunCommandId && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "accent",
				role: "status",
				"data-testid": "ext-batch-filter-banner",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
					"Showing batch ",
					meta.batchFilterRunCommandId,
					" (",
					meta.batchFilterWorkIds?.length ?? 0,
					" distinct Work(s))"
				] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					"data-testid": "ext-batch-filter-clear",
					onClick: () => bridge.clearBatchFilter(),
					children: "Show all"
				})]
			}),
			connection.phase !== "connected" && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "ext-sidepanel-reconnect-banner",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: writeDisabledReason ?? "Disconnected from Trove native host." }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
					type: "button",
					className: "trove-btn",
					"data-testid": "ext-sidepanel-resync-button",
					onClick: () => {
						bridge.resync({ reconnect: true });
					},
					children: "Reconnect & Resync"
				})]
			}),
			connection.phase === "connected" && !canQueryLibrary && libraryDisabledReason && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "trove-banner",
				"data-tone": "warning",
				role: "status",
				"data-testid": "ext-library-capability-banner",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: libraryDisabledReason })
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "trove-panel",
				"data-testid": "rating-workspace-panel",
				"data-compact": "true",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("header", {
						className: "trove-panel-toolbar",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "trove-toolbar-group",
							role: "tablist",
							"aria-label": "Rating filter",
							children: FILTER_OPTIONS.map((opt) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("button", {
								type: "button",
								role: "tab",
								"aria-selected": meta.activeRatingFilter === opt.id,
								disabled: !canQueryLibrary,
								"data-disabled-reason": !canQueryLibrary ? libraryDisabledReason ?? void 0 : void 0,
								title: !canQueryLibrary ? libraryDisabledReason ?? void 0 : void 0,
								className: meta.activeRatingFilter === opt.id ? "trove-btn trove-btn-primary" : "trove-btn",
								"data-rating-filter": opt.id,
								onClick: () => bridge.setRatingFilter(opt.id),
								children: opt.label
							}, opt.id))
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "trove-toolbar-group",
							children: [
								connection && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: connectionPhaseToStatus(connection.phase) }),
								!canWriteRating && writeDisabledReason && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
									className: "trove-disabled-reason",
									"data-testid": "workspace-readonly-reason",
									children: writeDisabledReason
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("button", {
									type: "button",
									className: "trove-btn",
									"aria-expanded": showActivity,
									"data-testid": "workspace-toggle-activity",
									onClick: () => setShowActivity((prev) => !prev),
									children: [
										"Jobs (",
										activity.badge.active_count,
										")"
									]
								})
							]
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(ActionBarPanel, {
						store: bridge.stores.actions,
						onIntent: (intent) => {
							bridge.handleActionIntent(intent);
						},
						...syncStatus ? { syncStatus } : {}
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "trove-rating-workspace",
						"data-compact": "true",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(ViewBrowserPanel, {
							store: bridge.stores.view,
							onIntent: (intent) => {
								bridge.handleViewIntent(intent);
							},
							canRate: canWriteRating,
							rateDisabledReason: writeDisabledReason,
							onRateRow: (row, stars) => {
								if (row.work_id) bridge.rateWork(row.work_id, stars);
							},
							onClearRowRating: (row) => {
								if (row.work_id) bridge.clearWorkRating(row.work_id);
							}
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(InspectorPanel, {
							store: bridge.stores.inspector,
							onIntent: (intent) => {
								bridge.handleInspectorIntent(intent);
							},
							onRateWork: (workId, stars, expectedVersion) => {
								bridge.rateWork(workId, stars, expectedVersion);
							},
							onClearWorkRating: (workId, expectedVersion) => {
								bridge.clearWorkRating(workId, expectedVersion);
							},
							canWriteRating,
							writeDisabledReason
						})]
					}),
					showActivity && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ExtensionJobsActivityPanel, {
						bridge,
						compact: true
					})
				]
			})
		]
	});
}
function mountExtensionSharedPanels({ doc = globalThis.document, win = globalThis.window, api = globalThis.chrome, bridge: providedBridge, isSidePanel: explicitSidePanel, syncInitial = true } = {}) {
	const isSidePanel = explicitSidePanel ?? (() => {
		try {
			return new URLSearchParams(win?.location?.search ?? "").get("view") === "sidepanel";
		} catch {
			return false;
		}
	})();
	const openLibraryTab = () => {
		const libraryBtn = doc?.getElementById?.("tab-btn-library");
		if (libraryBtn && !libraryBtn.hidden) libraryBtn.click();
	};
	const ownsBridge = !providedBridge;
	const bridge = providedBridge ?? createExtensionPanelBridge({
		api,
		isSidePanel,
		onOpenLibraryTab: openLibraryTab
	});
	const roots = [];
	const mountInto = (id, element) => {
		const container = doc?.getElementById?.(id);
		if (!container) return;
		const root = (0, import_client.createRoot)(container);
		root.render(element);
		roots.push(root);
	};
	mountInto("shared-popup-connection-root", import_react.createElement(PopupConnectionStatus, { bridge }));
	mountInto("shared-jobs-activity-root", import_react.createElement(PopupSharedJobsPanel, {
		bridge,
		compact: true
	}));
	if (isSidePanel) mountInto("shared-rating-workspace-root", import_react.createElement(SidePanelWorkspace, { bridge }));
	let unmounted = false;
	const unmount = () => {
		if (unmounted) return;
		unmounted = true;
		for (const root of roots) try {
			root.unmount();
		} catch {}
		roots.length = 0;
		if (ownsBridge) bridge.destroy();
	};
	win?.addEventListener?.("pagehide", unmount, { once: true });
	if (syncInitial) bridge.resync({ reconnect: false });
	return {
		bridge,
		isSidePanel,
		unmount,
		resync: () => bridge.resync({ reconnect: true })
	};
}
if (typeof window !== "undefined" && typeof document !== "undefined" && typeof Element !== "undefined" && typeof chrome !== "undefined" && document.getElementById("shared-jobs-activity-root") instanceof Element) mountExtensionSharedPanels();
//#endregion
var React = import_react.default;
var createRoot = import_client.createRoot;
var flushSync = import_react_dom.flushSync;
export { ActionBarPanel, CapabilityButton, CapabilityGate, EmptyState, InspectorPanel, JobsActivityPanel, PopupConnectionStatus, PopupSharedJobsPanel, ProgressRow, RatingControl, RatingWorkspacePanel, React, SidePanelWorkspace, StatusBadge, ViewBrowserPanel, connectionPhaseToStatus, createExtensionPanelBridge, createMemoryStoreAdapter, createRoot, describeHostCapabilities, describeRating100, flushSync, jobRowToProgressSnapshot, mountExtensionSharedPanels, syncCommitStateToStatus, useSnapshotStore };
