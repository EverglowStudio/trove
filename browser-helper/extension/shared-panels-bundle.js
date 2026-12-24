var __create = Object.create;
var __getProtoOf = Object.getPrototypeOf;
var __defProp = Object.defineProperty;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
function __accessProp(key) {
  return this[key];
}
var __toESMCache_node;
var __toESMCache_esm;
var __toESM = (mod, isNodeMode, target) => {
  var canCache = mod != null && typeof mod === "object";
  if (canCache) {
    var cache = isNodeMode ? __toESMCache_node ??= new WeakMap : __toESMCache_esm ??= new WeakMap;
    var cached = cache.get(mod);
    if (cached)
      return cached;
  }
  target = mod != null ? __create(__getProtoOf(mod)) : {};
  const to = isNodeMode || !mod || !mod.__esModule || !__hasOwnProp.call(mod, "default") ? __defProp(target, "default", { value: mod, enumerable: true }) : target;
  if (mod && typeof mod === "object" || typeof mod === "function") {
    for (let key of __getOwnPropNames(mod))
      if (!__hasOwnProp.call(to, key))
        __defProp(to, key, {
          get: __accessProp.bind(mod, key),
          enumerable: true
        });
  }
  if (canCache)
    cache.set(mod, to);
  return to;
};
var __commonJS = (cb, mod) => () => (mod || cb((mod = { exports: {} }).exports, mod), mod.exports);
var __esm = (fn, res, err) => () => {
  if (fn)
    try {
      res = fn(fn = 0);
    } catch (e) {
      err = [e];
    }
  if (err)
    throw err[0];
  return res;
};
var __exportCjs = (target, getters, setters) => {
  for (var name in getters)
    __defProp(target, name, {
      get: getters[name],
      set: setters[name],
      enumerable: true,
      configurable: true
    });
};

// node_modules/.bun/react@18.3.1/node_modules/react/cjs/react.production.min.js
var exports_react_production_min = {};
__exportCjs(exports_react_production_min, {
  Children: () => $Children,
  Component: () => $Component,
  Fragment: () => $Fragment,
  Profiler: () => $Profiler,
  PureComponent: () => $PureComponent,
  StrictMode: () => $StrictMode,
  Suspense: () => $Suspense,
  __SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED: () => $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED,
  act: () => $act,
  cloneElement: () => $cloneElement,
  createContext: () => $createContext,
  createElement: () => $createElement,
  createFactory: () => $createFactory,
  createRef: () => $createRef,
  forwardRef: () => $forwardRef,
  isValidElement: () => $isValidElement,
  lazy: () => $lazy,
  memo: () => $memo,
  startTransition: () => $startTransition,
  unstable_act: () => $unstable_act,
  useCallback: () => $useCallback,
  useContext: () => $useContext,
  useDebugValue: () => $useDebugValue,
  useDeferredValue: () => $useDeferredValue,
  useEffect: () => $useEffect,
  useId: () => $useId,
  useImperativeHandle: () => $useImperativeHandle,
  useInsertionEffect: () => $useInsertionEffect,
  useLayoutEffect: () => $useLayoutEffect,
  useMemo: () => $useMemo,
  useReducer: () => $useReducer,
  useRef: () => $useRef,
  useState: () => $useState,
  useSyncExternalStore: () => $useSyncExternalStore,
  useTransition: () => $useTransition,
  version: () => $version
}, {
  Children: (value) => $Children = value,
  Component: (value) => $Component = value,
  Fragment: (value) => $Fragment = value,
  Profiler: (value) => $Profiler = value,
  PureComponent: (value) => $PureComponent = value,
  StrictMode: (value) => $StrictMode = value,
  Suspense: (value) => $Suspense = value,
  __SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED: (value) => $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED = value,
  act: (value) => $act = value,
  cloneElement: (value) => $cloneElement = value,
  createContext: (value) => $createContext = value,
  createElement: (value) => $createElement = value,
  createFactory: (value) => $createFactory = value,
  createRef: (value) => $createRef = value,
  forwardRef: (value) => $forwardRef = value,
  isValidElement: (value) => $isValidElement = value,
  lazy: (value) => $lazy = value,
  memo: (value) => $memo = value,
  startTransition: (value) => $startTransition = value,
  unstable_act: (value) => $unstable_act = value,
  useCallback: (value) => $useCallback = value,
  useContext: (value) => $useContext = value,
  useDebugValue: (value) => $useDebugValue = value,
  useDeferredValue: (value) => $useDeferredValue = value,
  useEffect: (value) => $useEffect = value,
  useId: (value) => $useId = value,
  useImperativeHandle: (value) => $useImperativeHandle = value,
  useInsertionEffect: (value) => $useInsertionEffect = value,
  useLayoutEffect: (value) => $useLayoutEffect = value,
  useMemo: (value) => $useMemo = value,
  useReducer: (value) => $useReducer = value,
  useRef: (value) => $useRef = value,
  useState: (value) => $useState = value,
  useSyncExternalStore: (value) => $useSyncExternalStore = value,
  useTransition: (value) => $useTransition = value,
  version: (value) => $version = value
});
function A(a) {
  if (a === null || typeof a !== "object")
    return null;
  a = z && a[z] || a["@@iterator"];
  return typeof a === "function" ? a : null;
}
function E(a, b, e) {
  this.props = a;
  this.context = b;
  this.refs = D;
  this.updater = e || B;
}
function F() {}
function G(a, b, e) {
  this.props = a;
  this.context = b;
  this.refs = D;
  this.updater = e || B;
}
function M(a, b, e) {
  var d, c = {}, k = null, h = null;
  if (b != null)
    for (d in b.ref !== undefined && (h = b.ref), b.key !== undefined && (k = "" + b.key), b)
      J.call(b, d) && !L.hasOwnProperty(d) && (c[d] = b[d]);
  var g = arguments.length - 2;
  if (g === 1)
    c.children = e;
  else if (1 < g) {
    for (var f = Array(g), m = 0;m < g; m++)
      f[m] = arguments[m + 2];
    c.children = f;
  }
  if (a && a.defaultProps)
    for (d in g = a.defaultProps, g)
      c[d] === undefined && (c[d] = g[d]);
  return { $$typeof: l, type: a, key: k, ref: h, props: c, _owner: K.current };
}
function N(a, b) {
  return { $$typeof: l, type: a.type, key: b, ref: a.ref, props: a.props, _owner: a._owner };
}
function O(a) {
  return typeof a === "object" && a !== null && a.$$typeof === l;
}
function escape(a) {
  var b = { "=": "=0", ":": "=2" };
  return "$" + a.replace(/[=:]/g, function(a) {
    return b[a];
  });
}
function Q(a, b) {
  return typeof a === "object" && a !== null && a.key != null ? escape("" + a.key) : b.toString(36);
}
function R(a, b, e, d, c) {
  var k = typeof a;
  if (k === "undefined" || k === "boolean")
    a = null;
  var h = false;
  if (a === null)
    h = true;
  else
    switch (k) {
      case "string":
      case "number":
        h = true;
        break;
      case "object":
        switch (a.$$typeof) {
          case l:
          case n:
            h = true;
        }
    }
  if (h)
    return h = a, c = c(h), a = d === "" ? "." + Q(h, 0) : d, I(c) ? (e = "", a != null && (e = a.replace(P, "$&/") + "/"), R(c, b, e, "", function(a) {
      return a;
    })) : c != null && (O(c) && (c = N(c, e + (!c.key || h && h.key === c.key ? "" : ("" + c.key).replace(P, "$&/") + "/") + a)), b.push(c)), 1;
  h = 0;
  d = d === "" ? "." : d + ":";
  if (I(a))
    for (var g = 0;g < a.length; g++) {
      k = a[g];
      var f = d + Q(k, g);
      h += R(k, b, e, f, c);
    }
  else if (f = A(a), typeof f === "function")
    for (a = f.call(a), g = 0;!(k = a.next()).done; )
      k = k.value, f = d + Q(k, g++), h += R(k, b, e, f, c);
  else if (k === "object")
    throw b = String(a), Error("Objects are not valid as a React child (found: " + (b === "[object Object]" ? "object with keys {" + Object.keys(a).join(", ") + "}" : b) + "). If you meant to render a collection of children, use an array instead.");
  return h;
}
function S(a, b, e) {
  if (a == null)
    return a;
  var d = [], c = 0;
  R(a, d, "", "", function(a) {
    return b.call(e, a, c++);
  });
  return d;
}
function T(a) {
  if (a._status === -1) {
    var b = a._result;
    b = b();
    b.then(function(b) {
      if (a._status === 0 || a._status === -1)
        a._status = 1, a._result = b;
    }, function(b) {
      if (a._status === 0 || a._status === -1)
        a._status = 2, a._result = b;
    });
    a._status === -1 && (a._status = 0, a._result = b);
  }
  if (a._status === 1)
    return a._result.default;
  throw a._result;
}
function X() {
  throw Error("act(...) is not supported in production builds of React.");
}
var l, n, p, q, r, t, u, v, w, x, y, z, B, C, D, H, I, J, K, L, P, U, V, W, $Children, $Component, $Fragment, $Profiler, $PureComponent, $StrictMode, $Suspense, $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED, $act, $cloneElement = function(a, b, e) {
  if (a === null || a === undefined)
    throw Error("React.cloneElement(...): The argument must be a React element, but you passed " + a + ".");
  var d = C({}, a.props), { key: c, ref: k, _owner: h } = a;
  if (b != null) {
    b.ref !== undefined && (k = b.ref, h = K.current);
    b.key !== undefined && (c = "" + b.key);
    if (a.type && a.type.defaultProps)
      var g = a.type.defaultProps;
    for (f in b)
      J.call(b, f) && !L.hasOwnProperty(f) && (d[f] = b[f] === undefined && g !== undefined ? g[f] : b[f]);
  }
  var f = arguments.length - 2;
  if (f === 1)
    d.children = e;
  else if (1 < f) {
    g = Array(f);
    for (var m = 0;m < f; m++)
      g[m] = arguments[m + 2];
    d.children = g;
  }
  return { $$typeof: l, type: a.type, key: c, ref: k, props: d, _owner: h };
}, $createContext = function(a) {
  a = { $$typeof: u, _currentValue: a, _currentValue2: a, _threadCount: 0, Provider: null, Consumer: null, _defaultValue: null, _globalName: null };
  a.Provider = { $$typeof: t, _context: a };
  return a.Consumer = a;
}, $createElement, $createFactory = function(a) {
  var b = M.bind(null, a);
  b.type = a;
  return b;
}, $createRef = function() {
  return { current: null };
}, $forwardRef = function(a) {
  return { $$typeof: v, render: a };
}, $isValidElement, $lazy = function(a) {
  return { $$typeof: y, _payload: { _status: -1, _result: a }, _init: T };
}, $memo = function(a, b) {
  return { $$typeof: x, type: a, compare: b === undefined ? null : b };
}, $startTransition = function(a) {
  var b = V.transition;
  V.transition = {};
  try {
    a();
  } finally {
    V.transition = b;
  }
}, $unstable_act, $useCallback = function(a, b) {
  return U.current.useCallback(a, b);
}, $useContext = function(a) {
  return U.current.useContext(a);
}, $useDebugValue = function() {}, $useDeferredValue = function(a) {
  return U.current.useDeferredValue(a);
}, $useEffect = function(a, b) {
  return U.current.useEffect(a, b);
}, $useId = function() {
  return U.current.useId();
}, $useImperativeHandle = function(a, b, e) {
  return U.current.useImperativeHandle(a, b, e);
}, $useInsertionEffect = function(a, b) {
  return U.current.useInsertionEffect(a, b);
}, $useLayoutEffect = function(a, b) {
  return U.current.useLayoutEffect(a, b);
}, $useMemo = function(a, b) {
  return U.current.useMemo(a, b);
}, $useReducer = function(a, b, e) {
  return U.current.useReducer(a, b, e);
}, $useRef = function(a) {
  return U.current.useRef(a);
}, $useState = function(a) {
  return U.current.useState(a);
}, $useSyncExternalStore = function(a, b, e) {
  return U.current.useSyncExternalStore(a, b, e);
}, $useTransition = function() {
  return U.current.useTransition();
}, $version = "18.3.1";
var init_react_production_min = __esm(() => {
  l = Symbol.for("react.element");
  n = Symbol.for("react.portal");
  p = Symbol.for("react.fragment");
  q = Symbol.for("react.strict_mode");
  r = Symbol.for("react.profiler");
  t = Symbol.for("react.provider");
  u = Symbol.for("react.context");
  v = Symbol.for("react.forward_ref");
  w = Symbol.for("react.suspense");
  x = Symbol.for("react.memo");
  y = Symbol.for("react.lazy");
  z = Symbol.iterator;
  B = { isMounted: function() {
    return false;
  }, enqueueForceUpdate: function() {}, enqueueReplaceState: function() {}, enqueueSetState: function() {} };
  C = Object.assign;
  D = {};
  E.prototype.isReactComponent = {};
  E.prototype.setState = function(a, b) {
    if (typeof a !== "object" && typeof a !== "function" && a != null)
      throw Error("setState(...): takes an object of state variables to update or a function which returns an object of state variables.");
    this.updater.enqueueSetState(this, a, b, "setState");
  };
  E.prototype.forceUpdate = function(a) {
    this.updater.enqueueForceUpdate(this, a, "forceUpdate");
  };
  F.prototype = E.prototype;
  H = G.prototype = new F;
  H.constructor = G;
  C(H, E.prototype);
  H.isPureReactComponent = true;
  I = Array.isArray;
  J = Object.prototype.hasOwnProperty;
  K = { current: null };
  L = { key: true, ref: true, __self: true, __source: true };
  P = /\/+/g;
  U = { current: null };
  V = { transition: null };
  W = { ReactCurrentDispatcher: U, ReactCurrentBatchConfig: V, ReactCurrentOwner: K };
  $Children = { map: S, forEach: function(a, b, e) {
    S(a, function() {
      b.apply(this, arguments);
    }, e);
  }, count: function(a) {
    var b = 0;
    S(a, function() {
      b++;
    });
    return b;
  }, toArray: function(a) {
    return S(a, function(a) {
      return a;
    }) || [];
  }, only: function(a) {
    if (!O(a))
      throw Error("React.Children.only expected to receive a single React element child.");
    return a;
  } };
  $Component = E;
  $Fragment = p;
  $Profiler = r;
  $PureComponent = G;
  $StrictMode = q;
  $Suspense = w;
  $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED = W;
  $act = X;
  $createElement = M;
  $isValidElement = O;
  $unstable_act = X;
});

// apps/web/node_modules/react/index.js
var require_react = __commonJS(function(exports, module) {
  init_react_production_min();
  if (true) {
    module.exports = exports_react_production_min;
  }
});

// node_modules/.bun/scheduler@0.23.2/node_modules/scheduler/cjs/scheduler.production.min.js
var require_scheduler_production_min = __commonJS(function(exports) {
  function f(a, b) {
    var c = a.length;
    a.push(b);
    a:
      for (;0 < c; ) {
        var d = c - 1 >>> 1, e = a[d];
        if (0 < g(e, b))
          a[d] = b, a[c] = e, c = d;
        else
          break a;
      }
  }
  function h(a) {
    return a.length === 0 ? null : a[0];
  }
  function k(a) {
    if (a.length === 0)
      return null;
    var b = a[0], c = a.pop();
    if (c !== b) {
      a[0] = c;
      a:
        for (var d = 0, e = a.length, w = e >>> 1;d < w; ) {
          var m = 2 * (d + 1) - 1, C = a[m], n = m + 1, x = a[n];
          if (0 > g(C, c))
            n < e && 0 > g(x, C) ? (a[d] = x, a[n] = c, d = n) : (a[d] = C, a[m] = c, d = m);
          else if (n < e && 0 > g(x, c))
            a[d] = x, a[n] = c, d = n;
          else
            break a;
        }
    }
    return b;
  }
  function g(a, b) {
    var c = a.sortIndex - b.sortIndex;
    return c !== 0 ? c : a.id - b.id;
  }
  if (typeof performance === "object" && typeof performance.now === "function") {
    l = performance;
    exports.unstable_now = function() {
      return l.now();
    };
  } else {
    p = Date, q = p.now();
    exports.unstable_now = function() {
      return p.now() - q;
    };
  }
  var l;
  var p;
  var q;
  var r = [];
  var t = [];
  var u = 1;
  var v = null;
  var y = 3;
  var z = false;
  var A = false;
  var B = false;
  var D = typeof setTimeout === "function" ? setTimeout : null;
  var E = typeof clearTimeout === "function" ? clearTimeout : null;
  var F = typeof setImmediate !== "undefined" ? setImmediate : null;
  typeof navigator !== "undefined" && navigator.scheduling !== undefined && navigator.scheduling.isInputPending !== undefined && navigator.scheduling.isInputPending.bind(navigator.scheduling);
  function G(a) {
    for (var b = h(t);b !== null; ) {
      if (b.callback === null)
        k(t);
      else if (b.startTime <= a)
        k(t), b.sortIndex = b.expirationTime, f(r, b);
      else
        break;
      b = h(t);
    }
  }
  function H(a) {
    B = false;
    G(a);
    if (!A)
      if (h(r) !== null)
        A = true, I(J);
      else {
        var b = h(t);
        b !== null && K(H, b.startTime - a);
      }
  }
  function J(a, b) {
    A = false;
    B && (B = false, E(L), L = -1);
    z = true;
    var c = y;
    try {
      G(b);
      for (v = h(r);v !== null && (!(v.expirationTime > b) || a && !M()); ) {
        var d = v.callback;
        if (typeof d === "function") {
          v.callback = null;
          y = v.priorityLevel;
          var e = d(v.expirationTime <= b);
          b = exports.unstable_now();
          typeof e === "function" ? v.callback = e : v === h(r) && k(r);
          G(b);
        } else
          k(r);
        v = h(r);
      }
      if (v !== null)
        var w = true;
      else {
        var m = h(t);
        m !== null && K(H, m.startTime - b);
        w = false;
      }
      return w;
    } finally {
      v = null, y = c, z = false;
    }
  }
  var N = false;
  var O = null;
  var L = -1;
  var P = 5;
  var Q = -1;
  function M() {
    return exports.unstable_now() - Q < P ? false : true;
  }
  function R() {
    if (O !== null) {
      var a = exports.unstable_now();
      Q = a;
      var b = true;
      try {
        b = O(true, a);
      } finally {
        b ? S() : (N = false, O = null);
      }
    } else
      N = false;
  }
  var S;
  if (typeof F === "function")
    S = function() {
      F(R);
    };
  else if (typeof MessageChannel !== "undefined") {
    T = new MessageChannel, U = T.port2;
    T.port1.onmessage = R;
    S = function() {
      U.postMessage(null);
    };
  } else
    S = function() {
      D(R, 0);
    };
  var T;
  var U;
  function I(a) {
    O = a;
    N || (N = true, S());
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
    A || z || (A = true, I(J));
  };
  exports.unstable_forceFrameRate = function(a) {
    0 > a || 125 < a ? console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported") : P = 0 < a ? Math.floor(1000 / a) : 5;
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
      default:
        b = y;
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
      case 5:
        break;
      default:
        a = 3;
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
    typeof c === "object" && c !== null ? (c = c.delay, c = typeof c === "number" && 0 < c ? d + c : d) : c = d;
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
      default:
        e = 5000;
    }
    e = c + e;
    a = { id: u++, callback: b, priorityLevel: a, startTime: c, expirationTime: e, sortIndex: -1 };
    c > d ? (a.sortIndex = c, f(t, a), h(r) === null && a === h(t) && (B ? (E(L), L = -1) : B = true, K(H, c - d))) : (a.sortIndex = e, f(r, a), A || z || (A = true, I(J)));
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
});

// node_modules/.bun/scheduler@0.23.2/node_modules/scheduler/index.js
var require_scheduler = __commonJS(function(exports, module) {
  var scheduler_production_min = __toESM(require_scheduler_production_min());
  if (true) {
    module.exports = scheduler_production_min;
  }
});

// node_modules/.bun/react-dom@18.3.1+f4eacebf2041cd4f/node_modules/react-dom/cjs/react-dom.production.min.js
var exports_react_dom_production_min = {};
__exportCjs(exports_react_dom_production_min, {
  __SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED: () => $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED2,
  createPortal: () => $createPortal,
  createRoot: () => $createRoot,
  findDOMNode: () => $findDOMNode,
  flushSync: () => $flushSync,
  hydrate: () => $hydrate,
  hydrateRoot: () => $hydrateRoot,
  render: () => $render,
  unmountComponentAtNode: () => $unmountComponentAtNode,
  unstable_batchedUpdates: () => $unstable_batchedUpdates,
  unstable_renderSubtreeIntoContainer: () => $unstable_renderSubtreeIntoContainer,
  version: () => $version2
}, {
  __SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED: (value2) => $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED2 = value2,
  createPortal: (value2) => $createPortal = value2,
  createRoot: (value2) => $createRoot = value2,
  findDOMNode: (value2) => $findDOMNode = value2,
  flushSync: (value2) => $flushSync = value2,
  hydrate: (value2) => $hydrate = value2,
  hydrateRoot: (value2) => $hydrateRoot = value2,
  render: (value2) => $render = value2,
  unmountComponentAtNode: (value2) => $unmountComponentAtNode = value2,
  unstable_batchedUpdates: (value2) => $unstable_batchedUpdates = value2,
  unstable_renderSubtreeIntoContainer: (value2) => $unstable_renderSubtreeIntoContainer = value2,
  version: (value2) => $version2 = value2
});
function p2(a) {
  for (var b = "https://reactjs.org/docs/error-decoder.html?invariant=" + a, c = 1;c < arguments.length; c++)
    b += "&args[]=" + encodeURIComponent(arguments[c]);
  return "Minified React error #" + a + "; visit " + b + " for the full message or use the non-minified dev environment for full errors and additional helpful warnings.";
}
function fa(a, b) {
  ha(a, b);
  ha(a + "Capture", b);
}
function ha(a, b) {
  ea[a] = b;
  for (a = 0;a < b.length; a++)
    da.add(b[a]);
}
function oa(a) {
  if (ja.call(ma, a))
    return true;
  if (ja.call(la, a))
    return false;
  if (ka.test(a))
    return ma[a] = true;
  la[a] = true;
  return false;
}
function pa(a, b, c, d) {
  if (c !== null && c.type === 0)
    return false;
  switch (typeof b) {
    case "function":
    case "symbol":
      return true;
    case "boolean":
      if (d)
        return false;
      if (c !== null)
        return !c.acceptsBooleans;
      a = a.toLowerCase().slice(0, 5);
      return a !== "data-" && a !== "aria-";
    default:
      return false;
  }
}
function qa(a, b, c, d) {
  if (b === null || typeof b === "undefined" || pa(a, b, c, d))
    return true;
  if (d)
    return false;
  if (c !== null)
    switch (c.type) {
      case 3:
        return !b;
      case 4:
        return b === false;
      case 5:
        return isNaN(b);
      case 6:
        return isNaN(b) || 1 > b;
    }
  return false;
}
function v2(a, b, c, d, e, f, g) {
  this.acceptsBooleans = b === 2 || b === 3 || b === 4;
  this.attributeName = d;
  this.attributeNamespace = e;
  this.mustUseProperty = c;
  this.propertyName = a;
  this.type = b;
  this.sanitizeURL = f;
  this.removeEmptyString = g;
}
function sa(a) {
  return a[1].toUpperCase();
}
function ta(a, b, c, d) {
  var e = z2.hasOwnProperty(b) ? z2[b] : null;
  if (e !== null ? e.type !== 0 : d || !(2 < b.length) || b[0] !== "o" && b[0] !== "O" || b[1] !== "n" && b[1] !== "N")
    qa(b, c, e, d) && (c = null), d || e === null ? oa(b) && (c === null ? a.removeAttribute(b) : a.setAttribute(b, "" + c)) : e.mustUseProperty ? a[e.propertyName] = c === null ? e.type === 3 ? false : "" : c : (b = e.attributeName, d = e.attributeNamespace, c === null ? a.removeAttribute(b) : (e = e.type, c = e === 3 || e === 4 && c === true ? "" : "" + c, d ? a.setAttributeNS(d, b, c) : a.setAttribute(b, c)));
}
function Ka(a) {
  if (a === null || typeof a !== "object")
    return null;
  a = Ja && a[Ja] || a["@@iterator"];
  return typeof a === "function" ? a : null;
}
function Ma(a) {
  if (La === undefined)
    try {
      throw Error();
    } catch (c) {
      var b = c.stack.trim().match(/\n( *(at )?)/);
      La = b && b[1] || "";
    }
  return `
` + La + a;
}
function Oa(a, b) {
  if (!a || Na)
    return "";
  Na = true;
  var c = Error.prepareStackTrace;
  Error.prepareStackTrace = undefined;
  try {
    if (b)
      if (b = function() {
        throw Error();
      }, Object.defineProperty(b.prototype, "props", { set: function() {
        throw Error();
      } }), typeof Reflect === "object" && Reflect.construct) {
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
    if (l && d && typeof l.stack === "string") {
      for (var e = l.stack.split(`
`), f = d.stack.split(`
`), g = e.length - 1, h = f.length - 1;1 <= g && 0 <= h && e[g] !== f[h]; )
        h--;
      for (;1 <= g && 0 <= h; g--, h--)
        if (e[g] !== f[h]) {
          if (g !== 1 || h !== 1) {
            do
              if (g--, h--, 0 > h || e[g] !== f[h]) {
                var k = `
` + e[g].replace(" at new ", " at ");
                a.displayName && k.includes("<anonymous>") && (k = k.replace("<anonymous>", a.displayName));
                return k;
              }
            while (1 <= g && 0 <= h);
          }
          break;
        }
    }
  } finally {
    Na = false, Error.prepareStackTrace = c;
  }
  return (a = a ? a.displayName || a.name : "") ? Ma(a) : "";
}
function Pa(a) {
  switch (a.tag) {
    case 5:
      return Ma(a.type);
    case 16:
      return Ma("Lazy");
    case 13:
      return Ma("Suspense");
    case 19:
      return Ma("SuspenseList");
    case 0:
    case 2:
    case 15:
      return a = Oa(a.type, false), a;
    case 11:
      return a = Oa(a.type.render, false), a;
    case 1:
      return a = Oa(a.type, true), a;
    default:
      return "";
  }
}
function Qa(a) {
  if (a == null)
    return null;
  if (typeof a === "function")
    return a.displayName || a.name || null;
  if (typeof a === "string")
    return a;
  switch (a) {
    case ya:
      return "Fragment";
    case wa:
      return "Portal";
    case Aa:
      return "Profiler";
    case za:
      return "StrictMode";
    case Ea:
      return "Suspense";
    case Fa:
      return "SuspenseList";
  }
  if (typeof a === "object")
    switch (a.$$typeof) {
      case Ca:
        return (a.displayName || "Context") + ".Consumer";
      case Ba:
        return (a._context.displayName || "Context") + ".Provider";
      case Da:
        var b = a.render;
        a = a.displayName;
        a || (a = b.displayName || b.name || "", a = a !== "" ? "ForwardRef(" + a + ")" : "ForwardRef");
        return a;
      case Ga:
        return b = a.displayName || null, b !== null ? b : Qa(a.type) || "Memo";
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
    case 24:
      return "Cache";
    case 9:
      return (b.displayName || "Context") + ".Consumer";
    case 10:
      return (b._context.displayName || "Context") + ".Provider";
    case 18:
      return "DehydratedFragment";
    case 11:
      return a = b.render, a = a.displayName || a.name || "", b.displayName || (a !== "" ? "ForwardRef(" + a + ")" : "ForwardRef");
    case 7:
      return "Fragment";
    case 5:
      return b;
    case 4:
      return "Portal";
    case 3:
      return "Root";
    case 6:
      return "Text";
    case 16:
      return Qa(b);
    case 8:
      return b === za ? "StrictMode" : "Mode";
    case 22:
      return "Offscreen";
    case 12:
      return "Profiler";
    case 21:
      return "Scope";
    case 13:
      return "Suspense";
    case 19:
      return "SuspenseList";
    case 25:
      return "TracingMarker";
    case 1:
    case 0:
    case 17:
    case 2:
    case 14:
    case 15:
      if (typeof b === "function")
        return b.displayName || b.name || null;
      if (typeof b === "string")
        return b;
  }
  return null;
}
function Sa(a) {
  switch (typeof a) {
    case "boolean":
    case "number":
    case "string":
    case "undefined":
      return a;
    case "object":
      return a;
    default:
      return "";
  }
}
function Ta(a) {
  var b = a.type;
  return (a = a.nodeName) && a.toLowerCase() === "input" && (b === "checkbox" || b === "radio");
}
function Ua(a) {
  var b = Ta(a) ? "checked" : "value", c = Object.getOwnPropertyDescriptor(a.constructor.prototype, b), d = "" + a[b];
  if (!a.hasOwnProperty(b) && typeof c !== "undefined" && typeof c.get === "function" && typeof c.set === "function") {
    var { get: e, set: f } = c;
    Object.defineProperty(a, b, { configurable: true, get: function() {
      return e.call(this);
    }, set: function(a) {
      d = "" + a;
      f.call(this, a);
    } });
    Object.defineProperty(a, b, { enumerable: c.enumerable });
    return { getValue: function() {
      return d;
    }, setValue: function(a) {
      d = "" + a;
    }, stopTracking: function() {
      a._valueTracker = null;
      delete a[b];
    } };
  }
}
function Va(a) {
  a._valueTracker || (a._valueTracker = Ua(a));
}
function Wa(a) {
  if (!a)
    return false;
  var b = a._valueTracker;
  if (!b)
    return true;
  var c = b.getValue();
  var d = "";
  a && (d = Ta(a) ? a.checked ? "true" : "false" : a.value);
  a = d;
  return a !== c ? (b.setValue(a), true) : false;
}
function Xa(a) {
  a = a || (typeof document !== "undefined" ? document : undefined);
  if (typeof a === "undefined")
    return null;
  try {
    return a.activeElement || a.body;
  } catch (b) {
    return a.body;
  }
}
function Ya(a, b) {
  var c = b.checked;
  return A2({}, b, { defaultChecked: undefined, defaultValue: undefined, value: undefined, checked: c != null ? c : a._wrapperState.initialChecked });
}
function Za(a, b) {
  var c = b.defaultValue == null ? "" : b.defaultValue, d = b.checked != null ? b.checked : b.defaultChecked;
  c = Sa(b.value != null ? b.value : c);
  a._wrapperState = { initialChecked: d, initialValue: c, controlled: b.type === "checkbox" || b.type === "radio" ? b.checked != null : b.value != null };
}
function ab(a, b) {
  b = b.checked;
  b != null && ta(a, "checked", b, false);
}
function bb(a, b) {
  ab(a, b);
  var c = Sa(b.value), d = b.type;
  if (c != null)
    if (d === "number") {
      if (c === 0 && a.value === "" || a.value != c)
        a.value = "" + c;
    } else
      a.value !== "" + c && (a.value = "" + c);
  else if (d === "submit" || d === "reset") {
    a.removeAttribute("value");
    return;
  }
  b.hasOwnProperty("value") ? cb(a, b.type, c) : b.hasOwnProperty("defaultValue") && cb(a, b.type, Sa(b.defaultValue));
  b.checked == null && b.defaultChecked != null && (a.defaultChecked = !!b.defaultChecked);
}
function db(a, b, c) {
  if (b.hasOwnProperty("value") || b.hasOwnProperty("defaultValue")) {
    var d = b.type;
    if (!(d !== "submit" && d !== "reset" || b.value !== undefined && b.value !== null))
      return;
    b = "" + a._wrapperState.initialValue;
    c || b === a.value || (a.value = b);
    a.defaultValue = b;
  }
  c = a.name;
  c !== "" && (a.name = "");
  a.defaultChecked = !!a._wrapperState.initialChecked;
  c !== "" && (a.name = c);
}
function cb(a, b, c) {
  if (b !== "number" || Xa(a.ownerDocument) !== a)
    c == null ? a.defaultValue = "" + a._wrapperState.initialValue : a.defaultValue !== "" + c && (a.defaultValue = "" + c);
}
function fb(a, b, c, d) {
  a = a.options;
  if (b) {
    b = {};
    for (var e = 0;e < c.length; e++)
      b["$" + c[e]] = true;
    for (c = 0;c < a.length; c++)
      e = b.hasOwnProperty("$" + a[c].value), a[c].selected !== e && (a[c].selected = e), e && d && (a[c].defaultSelected = true);
  } else {
    c = "" + Sa(c);
    b = null;
    for (e = 0;e < a.length; e++) {
      if (a[e].value === c) {
        a[e].selected = true;
        d && (a[e].defaultSelected = true);
        return;
      }
      b !== null || a[e].disabled || (b = a[e]);
    }
    b !== null && (b.selected = true);
  }
}
function gb(a, b) {
  if (b.dangerouslySetInnerHTML != null)
    throw Error(p2(91));
  return A2({}, b, { value: undefined, defaultValue: undefined, children: "" + a._wrapperState.initialValue });
}
function hb(a, b) {
  var c = b.value;
  if (c == null) {
    c = b.children;
    b = b.defaultValue;
    if (c != null) {
      if (b != null)
        throw Error(p2(92));
      if (eb(c)) {
        if (1 < c.length)
          throw Error(p2(93));
        c = c[0];
      }
      b = c;
    }
    b == null && (b = "");
    c = b;
  }
  a._wrapperState = { initialValue: Sa(c) };
}
function ib(a, b) {
  var c = Sa(b.value), d = Sa(b.defaultValue);
  c != null && (c = "" + c, c !== a.value && (a.value = c), b.defaultValue == null && a.defaultValue !== c && (a.defaultValue = c));
  d != null && (a.defaultValue = "" + d);
}
function jb(a) {
  var b = a.textContent;
  b === a._wrapperState.initialValue && b !== "" && b !== null && (a.value = b);
}
function kb(a) {
  switch (a) {
    case "svg":
      return "http://www.w3.org/2000/svg";
    case "math":
      return "http://www.w3.org/1998/Math/MathML";
    default:
      return "http://www.w3.org/1999/xhtml";
  }
}
function lb(a, b) {
  return a == null || a === "http://www.w3.org/1999/xhtml" ? kb(b) : a === "http://www.w3.org/2000/svg" && b === "foreignObject" ? "http://www.w3.org/1999/xhtml" : a;
}
function ob(a, b) {
  if (b) {
    var c = a.firstChild;
    if (c && c === a.lastChild && c.nodeType === 3) {
      c.nodeValue = b;
      return;
    }
  }
  a.textContent = b;
}
function rb(a, b, c) {
  return b == null || typeof b === "boolean" || b === "" ? "" : c || typeof b !== "number" || b === 0 || pb.hasOwnProperty(a) && pb[a] ? ("" + b).trim() : b + "px";
}
function sb(a, b) {
  a = a.style;
  for (var c in b)
    if (b.hasOwnProperty(c)) {
      var d = c.indexOf("--") === 0, e = rb(c, b[c], d);
      c === "float" && (c = "cssFloat");
      d ? a.setProperty(c, e) : a[c] = e;
    }
}
function ub(a, b) {
  if (b) {
    if (tb[a] && (b.children != null || b.dangerouslySetInnerHTML != null))
      throw Error(p2(137, a));
    if (b.dangerouslySetInnerHTML != null) {
      if (b.children != null)
        throw Error(p2(60));
      if (typeof b.dangerouslySetInnerHTML !== "object" || !("__html" in b.dangerouslySetInnerHTML))
        throw Error(p2(61));
    }
    if (b.style != null && typeof b.style !== "object")
      throw Error(p2(62));
  }
}
function vb(a, b) {
  if (a.indexOf("-") === -1)
    return typeof b.is === "string";
  switch (a) {
    case "annotation-xml":
    case "color-profile":
    case "font-face":
    case "font-face-src":
    case "font-face-uri":
    case "font-face-format":
    case "font-face-name":
    case "missing-glyph":
      return false;
    default:
      return true;
  }
}
function xb(a) {
  a = a.target || a.srcElement || window;
  a.correspondingUseElement && (a = a.correspondingUseElement);
  return a.nodeType === 3 ? a.parentNode : a;
}
function Bb(a) {
  if (a = Cb(a)) {
    if (typeof yb !== "function")
      throw Error(p2(280));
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
    if (b)
      for (a = 0;a < b.length; a++)
        Bb(b[a]);
  }
}
function Gb(a, b) {
  return a(b);
}
function Hb() {}
function Jb(a, b, c) {
  if (Ib)
    return a(b, c);
  Ib = true;
  try {
    return Gb(a, b, c);
  } finally {
    if (Ib = false, zb !== null || Ab !== null)
      Hb(), Fb();
  }
}
function Kb(a, b) {
  var c = a.stateNode;
  if (c === null)
    return null;
  var d = Db(c);
  if (d === null)
    return null;
  c = d[b];
  a:
    switch (b) {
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
        (d = !d.disabled) || (a = a.type, d = !(a === "button" || a === "input" || a === "select" || a === "textarea"));
        a = !d;
        break a;
      default:
        a = false;
    }
  if (a)
    return null;
  if (c && typeof c !== "function")
    throw Error(p2(231, b, typeof c));
  return c;
}
function Nb(a, b, c, d, e, f, g, h, k) {
  var l = Array.prototype.slice.call(arguments, 3);
  try {
    b.apply(c, l);
  } catch (m) {
    this.onError(m);
  }
}
function Tb(a, b, c, d, e, f, g, h, k) {
  Ob = false;
  Pb = null;
  Nb.apply(Sb, arguments);
}
function Ub(a, b, c, d, e, f, g, h, k) {
  Tb.apply(this, arguments);
  if (Ob) {
    if (Ob) {
      var l = Pb;
      Ob = false;
      Pb = null;
    } else
      throw Error(p2(198));
    Qb || (Qb = true, Rb = l);
  }
}
function Vb(a) {
  var b = a, c = a;
  if (a.alternate)
    for (;b.return; )
      b = b.return;
  else {
    a = b;
    do
      b = a, (b.flags & 4098) !== 0 && (c = b.return), a = b.return;
    while (a);
  }
  return b.tag === 3 ? c : null;
}
function Wb(a) {
  if (a.tag === 13) {
    var b = a.memoizedState;
    b === null && (a = a.alternate, a !== null && (b = a.memoizedState));
    if (b !== null)
      return b.dehydrated;
  }
  return null;
}
function Xb(a) {
  if (Vb(a) !== a)
    throw Error(p2(188));
}
function Yb(a) {
  var b = a.alternate;
  if (!b) {
    b = Vb(a);
    if (b === null)
      throw Error(p2(188));
    return b !== a ? null : a;
  }
  for (var c = a, d = b;; ) {
    var e = c.return;
    if (e === null)
      break;
    var f = e.alternate;
    if (f === null) {
      d = e.return;
      if (d !== null) {
        c = d;
        continue;
      }
      break;
    }
    if (e.child === f.child) {
      for (f = e.child;f; ) {
        if (f === c)
          return Xb(e), a;
        if (f === d)
          return Xb(e), b;
        f = f.sibling;
      }
      throw Error(p2(188));
    }
    if (c.return !== d.return)
      c = e, d = f;
    else {
      for (var g = false, h = e.child;h; ) {
        if (h === c) {
          g = true;
          c = e;
          d = f;
          break;
        }
        if (h === d) {
          g = true;
          d = e;
          c = f;
          break;
        }
        h = h.sibling;
      }
      if (!g) {
        for (h = f.child;h; ) {
          if (h === c) {
            g = true;
            c = f;
            d = e;
            break;
          }
          if (h === d) {
            g = true;
            d = f;
            c = e;
            break;
          }
          h = h.sibling;
        }
        if (!g)
          throw Error(p2(189));
      }
    }
    if (c.alternate !== d)
      throw Error(p2(190));
  }
  if (c.tag !== 3)
    throw Error(p2(188));
  return c.stateNode.current === c ? a : b;
}
function Zb(a) {
  a = Yb(a);
  return a !== null ? $b(a) : null;
}
function $b(a) {
  if (a.tag === 5 || a.tag === 6)
    return a;
  for (a = a.child;a !== null; ) {
    var b = $b(a);
    if (b !== null)
      return b;
    a = a.sibling;
  }
  return null;
}
function mc(a) {
  if (lc && typeof lc.onCommitFiberRoot === "function")
    try {
      lc.onCommitFiberRoot(kc, a, undefined, (a.current.flags & 128) === 128);
    } catch (b) {}
}
function nc(a) {
  a >>>= 0;
  return a === 0 ? 32 : 31 - (pc(a) / qc | 0) | 0;
}
function tc(a) {
  switch (a & -a) {
    case 1:
      return 1;
    case 2:
      return 2;
    case 4:
      return 4;
    case 8:
      return 8;
    case 16:
      return 16;
    case 32:
      return 32;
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
      return a & 4194240;
    case 4194304:
    case 8388608:
    case 16777216:
    case 33554432:
    case 67108864:
      return a & 130023424;
    case 134217728:
      return 134217728;
    case 268435456:
      return 268435456;
    case 536870912:
      return 536870912;
    case 1073741824:
      return 1073741824;
    default:
      return a;
  }
}
function uc(a, b) {
  var c = a.pendingLanes;
  if (c === 0)
    return 0;
  var d = 0, e = a.suspendedLanes, f = a.pingedLanes, g = c & 268435455;
  if (g !== 0) {
    var h = g & ~e;
    h !== 0 ? d = tc(h) : (f &= g, f !== 0 && (d = tc(f)));
  } else
    g = c & ~e, g !== 0 ? d = tc(g) : f !== 0 && (d = tc(f));
  if (d === 0)
    return 0;
  if (b !== 0 && b !== d && (b & e) === 0 && (e = d & -d, f = b & -b, e >= f || e === 16 && (f & 4194240) !== 0))
    return b;
  (d & 4) !== 0 && (d |= c & 16);
  b = a.entangledLanes;
  if (b !== 0)
    for (a = a.entanglements, b &= d;0 < b; )
      c = 31 - oc(b), e = 1 << c, d |= a[c], b &= ~e;
  return d;
}
function vc(a, b) {
  switch (a) {
    case 1:
    case 2:
    case 4:
      return b + 250;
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
    case 2097152:
      return b + 5000;
    case 4194304:
    case 8388608:
    case 16777216:
    case 33554432:
    case 67108864:
      return -1;
    case 134217728:
    case 268435456:
    case 536870912:
    case 1073741824:
      return -1;
    default:
      return -1;
  }
}
function wc(a, b) {
  for (var { suspendedLanes: c, pingedLanes: d, expirationTimes: e, pendingLanes: f } = a;0 < f; ) {
    var g = 31 - oc(f), h = 1 << g, k = e[g];
    if (k === -1) {
      if ((h & c) === 0 || (h & d) !== 0)
        e[g] = vc(h, b);
    } else
      k <= b && (a.expiredLanes |= h);
    f &= ~h;
  }
}
function xc(a) {
  a = a.pendingLanes & -1073741825;
  return a !== 0 ? a : a & 1073741824 ? 1073741824 : 0;
}
function yc() {
  var a = rc;
  rc <<= 1;
  (rc & 4194240) === 0 && (rc = 64);
  return a;
}
function zc(a) {
  for (var b = [], c = 0;31 > c; c++)
    b.push(a);
  return b;
}
function Ac(a, b, c) {
  a.pendingLanes |= b;
  b !== 536870912 && (a.suspendedLanes = 0, a.pingedLanes = 0);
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
  for (a = a.expirationTimes;0 < c; ) {
    var e = 31 - oc(c), f = 1 << e;
    b[e] = 0;
    d[e] = -1;
    a[e] = -1;
    c &= ~f;
  }
}
function Cc(a, b) {
  var c = a.entangledLanes |= b;
  for (a = a.entanglements;c; ) {
    var d = 31 - oc(c), e = 1 << d;
    e & b | a[d] & b && (a[d] |= b);
    c &= ~e;
  }
}
function Dc(a) {
  a &= -a;
  return 1 < a ? 4 < a ? (a & 268435455) !== 0 ? 16 : 536870912 : 4 : 1;
}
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
    case "lostpointercapture":
      Pc.delete(b.pointerId);
  }
}
function Tc(a, b, c, d, e, f) {
  if (a === null || a.nativeEvent !== f)
    return a = { blockedOn: b, domEventName: c, eventSystemFlags: d, nativeEvent: f, targetContainers: [e] }, b !== null && (b = Cb(b), b !== null && Fc(b)), a;
  a.eventSystemFlags |= d;
  b = a.targetContainers;
  e !== null && b.indexOf(e) === -1 && b.push(e);
  return a;
}
function Uc(a, b, c, d, e) {
  switch (b) {
    case "focusin":
      return Lc = Tc(Lc, a, b, c, d, e), true;
    case "dragenter":
      return Mc = Tc(Mc, a, b, c, d, e), true;
    case "mouseover":
      return Nc = Tc(Nc, a, b, c, d, e), true;
    case "pointerover":
      var f = e.pointerId;
      Oc.set(f, Tc(Oc.get(f) || null, a, b, c, d, e));
      return true;
    case "gotpointercapture":
      return f = e.pointerId, Pc.set(f, Tc(Pc.get(f) || null, a, b, c, d, e)), true;
  }
  return false;
}
function Vc(a) {
  var b = Wc(a.target);
  if (b !== null) {
    var c = Vb(b);
    if (c !== null) {
      if (b = c.tag, b === 13) {
        if (b = Wb(c), b !== null) {
          a.blockedOn = b;
          Ic(a.priority, function() {
            Gc(c);
          });
          return;
        }
      } else if (b === 3 && c.stateNode.current.memoizedState.isDehydrated) {
        a.blockedOn = c.tag === 3 ? c.stateNode.containerInfo : null;
        return;
      }
    }
  }
  a.blockedOn = null;
}
function Xc(a) {
  if (a.blockedOn !== null)
    return false;
  for (var b = a.targetContainers;0 < b.length; ) {
    var c = Yc(a.domEventName, a.eventSystemFlags, b[0], a.nativeEvent);
    if (c === null) {
      c = a.nativeEvent;
      var d = new c.constructor(c.type, c);
      wb = d;
      c.target.dispatchEvent(d);
      wb = null;
    } else
      return b = Cb(c), b !== null && Fc(b), a.blockedOn = c, false;
    b.shift();
  }
  return true;
}
function Zc(a, b, c) {
  Xc(a) && c.delete(b);
}
function $c() {
  Jc = false;
  Lc !== null && Xc(Lc) && (Lc = null);
  Mc !== null && Xc(Mc) && (Mc = null);
  Nc !== null && Xc(Nc) && (Nc = null);
  Oc.forEach(Zc);
  Pc.forEach(Zc);
}
function ad(a, b) {
  a.blockedOn === b && (a.blockedOn = null, Jc || (Jc = true, ca.unstable_scheduleCallback(ca.unstable_NormalPriority, $c)));
}
function bd(a) {
  function b(b) {
    return ad(b, a);
  }
  if (0 < Kc.length) {
    ad(Kc[0], a);
    for (var c = 1;c < Kc.length; c++) {
      var d = Kc[c];
      d.blockedOn === a && (d.blockedOn = null);
    }
  }
  Lc !== null && ad(Lc, a);
  Mc !== null && ad(Mc, a);
  Nc !== null && ad(Nc, a);
  Oc.forEach(b);
  Pc.forEach(b);
  for (c = 0;c < Qc.length; c++)
    d = Qc[c], d.blockedOn === a && (d.blockedOn = null);
  for (;0 < Qc.length && (c = Qc[0], c.blockedOn === null); )
    Vc(c), c.blockedOn === null && Qc.shift();
}
function ed(a, b, c, d) {
  var e = C2, f = cd.transition;
  cd.transition = null;
  try {
    C2 = 1, fd(a, b, c, d);
  } finally {
    C2 = e, cd.transition = f;
  }
}
function gd(a, b, c, d) {
  var e = C2, f = cd.transition;
  cd.transition = null;
  try {
    C2 = 4, fd(a, b, c, d);
  } finally {
    C2 = e, cd.transition = f;
  }
}
function fd(a, b, c, d) {
  if (dd) {
    var e = Yc(a, b, c, d);
    if (e === null)
      hd(a, b, d, id, c), Sc(a, d);
    else if (Uc(e, a, b, c, d))
      d.stopPropagation();
    else if (Sc(a, d), b & 4 && -1 < Rc.indexOf(a)) {
      for (;e !== null; ) {
        var f = Cb(e);
        f !== null && Ec(f);
        f = Yc(a, b, c, d);
        f === null && hd(a, b, d, id, c);
        if (f === e)
          break;
        e = f;
      }
      e !== null && d.stopPropagation();
    } else
      hd(a, b, d, null, c);
  }
}
function Yc(a, b, c, d) {
  id = null;
  a = xb(d);
  a = Wc(a);
  if (a !== null)
    if (b = Vb(a), b === null)
      a = null;
    else if (c = b.tag, c === 13) {
      a = Wb(b);
      if (a !== null)
        return a;
      a = null;
    } else if (c === 3) {
      if (b.stateNode.current.memoizedState.isDehydrated)
        return b.tag === 3 ? b.stateNode.containerInfo : null;
      a = null;
    } else
      b !== a && (a = null);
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
    case "selectstart":
      return 1;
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
    case "pointerleave":
      return 4;
    case "message":
      switch (ec()) {
        case fc:
          return 1;
        case gc:
          return 4;
        case hc:
        case ic:
          return 16;
        case jc:
          return 536870912;
        default:
          return 16;
      }
    default:
      return 16;
  }
}
function nd() {
  if (md)
    return md;
  var a, b = ld, c = b.length, d, e = "value" in kd ? kd.value : kd.textContent, f = e.length;
  for (a = 0;a < c && b[a] === e[a]; a++)
    ;
  var g = c - a;
  for (d = 1;d <= g && b[c - d] === e[f - d]; d++)
    ;
  return md = e.slice(a, 1 < d ? 1 - d : undefined);
}
function od(a) {
  var b = a.keyCode;
  "charCode" in a ? (a = a.charCode, a === 0 && b === 13 && (a = 13)) : a = b;
  a === 10 && (a = 13);
  return 32 <= a || a === 13 ? a : 0;
}
function pd() {
  return true;
}
function qd() {
  return false;
}
function rd(a) {
  function b(b, d, e, f, g) {
    this._reactName = b;
    this._targetInst = e;
    this.type = d;
    this.nativeEvent = f;
    this.target = g;
    this.currentTarget = null;
    for (var c in a)
      a.hasOwnProperty(c) && (b = a[c], this[c] = b ? b(f) : f[c]);
    this.isDefaultPrevented = (f.defaultPrevented != null ? f.defaultPrevented : f.returnValue === false) ? pd : qd;
    this.isPropagationStopped = qd;
    return this;
  }
  A2(b.prototype, { preventDefault: function() {
    this.defaultPrevented = true;
    var a = this.nativeEvent;
    a && (a.preventDefault ? a.preventDefault() : typeof a.returnValue !== "unknown" && (a.returnValue = false), this.isDefaultPrevented = pd);
  }, stopPropagation: function() {
    var a = this.nativeEvent;
    a && (a.stopPropagation ? a.stopPropagation() : typeof a.cancelBubble !== "unknown" && (a.cancelBubble = true), this.isPropagationStopped = pd);
  }, persist: function() {}, isPersistent: pd });
  return b;
}
function Pd(a) {
  var b = this.nativeEvent;
  return b.getModifierState ? b.getModifierState(a) : (a = Od[a]) ? !!b[a] : false;
}
function zd() {
  return Pd;
}
function ge(a, b) {
  switch (a) {
    case "keyup":
      return $d.indexOf(b.keyCode) !== -1;
    case "keydown":
      return b.keyCode !== 229;
    case "keypress":
    case "mousedown":
    case "focusout":
      return true;
    default:
      return false;
  }
}
function he(a) {
  a = a.detail;
  return typeof a === "object" && "data" in a ? a.data : null;
}
function je(a, b) {
  switch (a) {
    case "compositionend":
      return he(b);
    case "keypress":
      if (b.which !== 32)
        return null;
      fe = true;
      return ee;
    case "textInput":
      return a = b.data, a === ee && fe ? null : a;
    default:
      return null;
  }
}
function ke(a, b) {
  if (ie)
    return a === "compositionend" || !ae && ge(a, b) ? (a = nd(), md = ld = kd = null, ie = false, a) : null;
  switch (a) {
    case "paste":
      return null;
    case "keypress":
      if (!(b.ctrlKey || b.altKey || b.metaKey) || b.ctrlKey && b.altKey) {
        if (b.char && 1 < b.char.length)
          return b.char;
        if (b.which)
          return String.fromCharCode(b.which);
      }
      return null;
    case "compositionend":
      return de && b.locale !== "ko" ? null : b.data;
    default:
      return null;
  }
}
function me(a) {
  var b = a && a.nodeName && a.nodeName.toLowerCase();
  return b === "input" ? !!le[a.type] : b === "textarea" ? true : false;
}
function ne(a, b, c, d) {
  Eb(d);
  b = oe(b, "onChange");
  0 < b.length && (c = new td("onChange", "change", null, c, d), a.push({ event: c, listeners: b }));
}
function re(a) {
  se(a, 0);
}
function te(a) {
  var b = ue(a);
  if (Wa(b))
    return a;
}
function ve(a, b) {
  if (a === "change")
    return b;
}
function Ae() {
  pe && (pe.detachEvent("onpropertychange", Be), qe = pe = null);
}
function Be(a) {
  if (a.propertyName === "value" && te(qe)) {
    var b = [];
    ne(b, qe, a, xb(a));
    Jb(re, b);
  }
}
function Ce(a, b, c) {
  a === "focusin" ? (Ae(), pe = b, qe = c, pe.attachEvent("onpropertychange", Be)) : a === "focusout" && Ae();
}
function De(a) {
  if (a === "selectionchange" || a === "keyup" || a === "keydown")
    return te(qe);
}
function Ee(a, b) {
  if (a === "click")
    return te(b);
}
function Fe(a, b) {
  if (a === "input" || a === "change")
    return te(b);
}
function Ge(a, b) {
  return a === b && (a !== 0 || 1 / a === 1 / b) || a !== a && b !== b;
}
function Ie(a, b) {
  if (He(a, b))
    return true;
  if (typeof a !== "object" || a === null || typeof b !== "object" || b === null)
    return false;
  var c = Object.keys(a), d = Object.keys(b);
  if (c.length !== d.length)
    return false;
  for (d = 0;d < c.length; d++) {
    var e = c[d];
    if (!ja.call(b, e) || !He(a[e], b[e]))
      return false;
  }
  return true;
}
function Je(a) {
  for (;a && a.firstChild; )
    a = a.firstChild;
  return a;
}
function Ke(a, b) {
  var c = Je(a);
  a = 0;
  for (var d;c; ) {
    if (c.nodeType === 3) {
      d = a + c.textContent.length;
      if (a <= b && d >= b)
        return { node: c, offset: b - a };
      a = d;
    }
    a: {
      for (;c; ) {
        if (c.nextSibling) {
          c = c.nextSibling;
          break a;
        }
        c = c.parentNode;
      }
      c = undefined;
    }
    c = Je(c);
  }
}
function Le(a, b) {
  return a && b ? a === b ? true : a && a.nodeType === 3 ? false : b && b.nodeType === 3 ? Le(a, b.parentNode) : "contains" in a ? a.contains(b) : a.compareDocumentPosition ? !!(a.compareDocumentPosition(b) & 16) : false : false;
}
function Me() {
  for (var a = window, b = Xa();b instanceof a.HTMLIFrameElement; ) {
    try {
      var c = typeof b.contentWindow.location.href === "string";
    } catch (d) {
      c = false;
    }
    if (c)
      a = b.contentWindow;
    else
      break;
    b = Xa(a.document);
  }
  return b;
}
function Ne(a) {
  var b = a && a.nodeName && a.nodeName.toLowerCase();
  return b && (b === "input" && (a.type === "text" || a.type === "search" || a.type === "tel" || a.type === "url" || a.type === "password") || b === "textarea" || a.contentEditable === "true");
}
function Oe(a) {
  var b = Me(), c = a.focusedElem, d = a.selectionRange;
  if (b !== c && c && c.ownerDocument && Le(c.ownerDocument.documentElement, c)) {
    if (d !== null && Ne(c)) {
      if (b = d.start, a = d.end, a === undefined && (a = b), "selectionStart" in c)
        c.selectionStart = b, c.selectionEnd = Math.min(a, c.value.length);
      else if (a = (b = c.ownerDocument || document) && b.defaultView || window, a.getSelection) {
        a = a.getSelection();
        var e = c.textContent.length, f = Math.min(d.start, e);
        d = d.end === undefined ? f : Math.min(d.end, e);
        !a.extend && f > d && (e = d, d = f, f = e);
        e = Ke(c, f);
        var g = Ke(c, d);
        e && g && (a.rangeCount !== 1 || a.anchorNode !== e.node || a.anchorOffset !== e.offset || a.focusNode !== g.node || a.focusOffset !== g.offset) && (b = b.createRange(), b.setStart(e.node, e.offset), a.removeAllRanges(), f > d ? (a.addRange(b), a.extend(g.node, g.offset)) : (b.setEnd(g.node, g.offset), a.addRange(b)));
      }
    }
    b = [];
    for (a = c;a = a.parentNode; )
      a.nodeType === 1 && b.push({ element: a, left: a.scrollLeft, top: a.scrollTop });
    typeof c.focus === "function" && c.focus();
    for (c = 0;c < b.length; c++)
      a = b[c], a.element.scrollLeft = a.left, a.element.scrollTop = a.top;
  }
}
function Ue(a, b, c) {
  var d = c.window === c ? c.document : c.nodeType === 9 ? c : c.ownerDocument;
  Te || Qe == null || Qe !== Xa(d) || (d = Qe, ("selectionStart" in d) && Ne(d) ? d = { start: d.selectionStart, end: d.selectionEnd } : (d = (d.ownerDocument && d.ownerDocument.defaultView || window).getSelection(), d = { anchorNode: d.anchorNode, anchorOffset: d.anchorOffset, focusNode: d.focusNode, focusOffset: d.focusOffset }), Se && Ie(Se, d) || (Se = d, d = oe(Re, "onSelect"), 0 < d.length && (b = new td("onSelect", "select", null, b, c), a.push({ event: b, listeners: d }), b.target = Qe)));
}
function Ve(a, b) {
  var c = {};
  c[a.toLowerCase()] = b.toLowerCase();
  c["Webkit" + a] = "webkit" + b;
  c["Moz" + a] = "moz" + b;
  return c;
}
function Ze(a) {
  if (Xe[a])
    return Xe[a];
  if (!We[a])
    return a;
  var b = We[a], c;
  for (c in b)
    if (b.hasOwnProperty(c) && c in Ye)
      return Xe[a] = b[c];
  return a;
}
function ff(a, b) {
  df.set(a, b);
  fa(b, [a]);
}
function nf(a, b, c) {
  var d = a.type || "unknown-event";
  a.currentTarget = c;
  Ub(d, b, undefined, a);
  a.currentTarget = null;
}
function se(a, b) {
  b = (b & 4) !== 0;
  for (var c = 0;c < a.length; c++) {
    var d = a[c], e = d.event;
    d = d.listeners;
    a: {
      var f = undefined;
      if (b)
        for (var g = d.length - 1;0 <= g; g--) {
          var h = d[g], k = h.instance, l = h.currentTarget;
          h = h.listener;
          if (k !== f && e.isPropagationStopped())
            break a;
          nf(e, h, l);
          f = k;
        }
      else
        for (g = 0;g < d.length; g++) {
          h = d[g];
          k = h.instance;
          l = h.currentTarget;
          h = h.listener;
          if (k !== f && e.isPropagationStopped())
            break a;
          nf(e, h, l);
          f = k;
        }
    }
  }
  if (Qb)
    throw a = Rb, Qb = false, Rb = null, a;
}
function D2(a, b) {
  var c = b[of];
  c === undefined && (c = b[of] = new Set);
  var d = a + "__bubble";
  c.has(d) || (pf(b, a, 2, false), c.add(d));
}
function qf(a, b, c) {
  var d = 0;
  b && (d |= 4);
  pf(c, a, d, b);
}
function sf(a) {
  if (!a[rf]) {
    a[rf] = true;
    da.forEach(function(b) {
      b !== "selectionchange" && (mf.has(b) || qf(b, false, a), qf(b, true, a));
    });
    var b = a.nodeType === 9 ? a : a.ownerDocument;
    b === null || b[rf] || (b[rf] = true, qf("selectionchange", false, b));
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
    default:
      e = fd;
  }
  c = e.bind(null, b, c, a);
  e = undefined;
  !Lb || b !== "touchstart" && b !== "touchmove" && b !== "wheel" || (e = true);
  d ? e !== undefined ? a.addEventListener(b, c, { capture: true, passive: e }) : a.addEventListener(b, c, true) : e !== undefined ? a.addEventListener(b, c, { passive: e }) : a.addEventListener(b, c, false);
}
function hd(a, b, c, d, e) {
  var f = d;
  if ((b & 1) === 0 && (b & 2) === 0 && d !== null)
    a:
      for (;; ) {
        if (d === null)
          return;
        var g = d.tag;
        if (g === 3 || g === 4) {
          var h = d.stateNode.containerInfo;
          if (h === e || h.nodeType === 8 && h.parentNode === e)
            break;
          if (g === 4)
            for (g = d.return;g !== null; ) {
              var k = g.tag;
              if (k === 3 || k === 4) {
                if (k = g.stateNode.containerInfo, k === e || k.nodeType === 8 && k.parentNode === e)
                  return;
              }
              g = g.return;
            }
          for (;h !== null; ) {
            g = Wc(h);
            if (g === null)
              return;
            k = g.tag;
            if (k === 5 || k === 6) {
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
      if (h !== undefined) {
        var k = td, n = a;
        switch (a) {
          case "keypress":
            if (od(c) === 0)
              break a;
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
          case "click":
            if (c.button === 2)
              break a;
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
          case "pointerup":
            k = Td;
        }
        var t = (b & 4) !== 0, J = !t && a === "scroll", x = t ? h !== null ? h + "Capture" : null : h;
        t = [];
        for (var w = d, u;w !== null; ) {
          u = w;
          var F = u.stateNode;
          u.tag === 5 && F !== null && (u = F, x !== null && (F = Kb(w, x), F != null && t.push(tf(w, F, u))));
          if (J)
            break;
          w = w.return;
        }
        0 < t.length && (h = new k(h, n, null, c, e), g.push({ event: h, listeners: t }));
      }
    }
    if ((b & 7) === 0) {
      a: {
        h = a === "mouseover" || a === "pointerover";
        k = a === "mouseout" || a === "pointerout";
        if (h && c !== wb && (n = c.relatedTarget || c.fromElement) && (Wc(n) || n[uf]))
          break a;
        if (k || h) {
          h = e.window === e ? e : (h = e.ownerDocument) ? h.defaultView || h.parentWindow : window;
          if (k) {
            if (n = c.relatedTarget || c.toElement, k = d, n = n ? Wc(n) : null, n !== null && (J = Vb(n), n !== J || n.tag !== 5 && n.tag !== 6))
              n = null;
          } else
            k = null, n = d;
          if (k !== n) {
            t = Bd;
            F = "onMouseLeave";
            x = "onMouseEnter";
            w = "mouse";
            if (a === "pointerout" || a === "pointerover")
              t = Td, F = "onPointerLeave", x = "onPointerEnter", w = "pointer";
            J = k == null ? h : ue(k);
            u = n == null ? h : ue(n);
            h = new t(F, w + "leave", k, c, e);
            h.target = J;
            h.relatedTarget = u;
            F = null;
            Wc(e) === d && (t = new t(x, w + "enter", n, c, e), t.target = u, t.relatedTarget = J, F = t);
            J = F;
            if (k && n)
              b: {
                t = k;
                x = n;
                w = 0;
                for (u = t;u; u = vf(u))
                  w++;
                u = 0;
                for (F = x;F; F = vf(F))
                  u++;
                for (;0 < w - u; )
                  t = vf(t), w--;
                for (;0 < u - w; )
                  x = vf(x), u--;
                for (;w--; ) {
                  if (t === x || x !== null && t === x.alternate)
                    break b;
                  t = vf(t);
                  x = vf(x);
                }
                t = null;
              }
            else
              t = null;
            k !== null && wf(g, h, k, t, false);
            n !== null && J !== null && wf(g, J, n, t, true);
          }
        }
      }
      a: {
        h = d ? ue(d) : window;
        k = h.nodeName && h.nodeName.toLowerCase();
        if (k === "select" || k === "input" && h.type === "file")
          var na = ve;
        else if (me(h))
          if (we)
            na = Fe;
          else {
            na = De;
            var xa = Ce;
          }
        else
          (k = h.nodeName) && k.toLowerCase() === "input" && (h.type === "checkbox" || h.type === "radio") && (na = Ee);
        if (na && (na = na(a, d))) {
          ne(g, na, c, e);
          break a;
        }
        xa && xa(a, h, d);
        a === "focusout" && (xa = h._wrapperState) && xa.controlled && h.type === "number" && cb(h, "number", h.value);
      }
      xa = d ? ue(d) : window;
      switch (a) {
        case "focusin":
          if (me(xa) || xa.contentEditable === "true")
            Qe = xa, Re = d, Se = null;
          break;
        case "focusout":
          Se = Re = Qe = null;
          break;
        case "mousedown":
          Te = true;
          break;
        case "contextmenu":
        case "mouseup":
        case "dragend":
          Te = false;
          Ue(g, c, e);
          break;
        case "selectionchange":
          if (Pe)
            break;
        case "keydown":
        case "keyup":
          Ue(g, c, e);
      }
      var $a;
      if (ae)
        b: {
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
          ba = undefined;
        }
      else
        ie ? ge(a, c) && (ba = "onCompositionEnd") : a === "keydown" && c.keyCode === 229 && (ba = "onCompositionStart");
      ba && (de && c.locale !== "ko" && (ie || ba !== "onCompositionStart" ? ba === "onCompositionEnd" && ie && ($a = nd()) : (kd = e, ld = ("value" in kd) ? kd.value : kd.textContent, ie = true)), xa = oe(d, ba), 0 < xa.length && (ba = new Ld(ba, a, null, c, e), g.push({ event: ba, listeners: xa }), $a ? ba.data = $a : ($a = he(c), $a !== null && (ba.data = $a))));
      if ($a = ce ? je(a, c) : ke(a, c))
        d = oe(d, "onBeforeInput"), 0 < d.length && (e = new Ld("onBeforeInput", "beforeinput", null, c, e), g.push({ event: e, listeners: d }), e.data = $a);
    }
    se(g, b);
  });
}
function tf(a, b, c) {
  return { instance: a, listener: b, currentTarget: c };
}
function oe(a, b) {
  for (var c = b + "Capture", d = [];a !== null; ) {
    var e = a, f = e.stateNode;
    e.tag === 5 && f !== null && (e = f, f = Kb(a, c), f != null && d.unshift(tf(a, f, e)), f = Kb(a, b), f != null && d.push(tf(a, f, e)));
    a = a.return;
  }
  return d;
}
function vf(a) {
  if (a === null)
    return null;
  do
    a = a.return;
  while (a && a.tag !== 5);
  return a ? a : null;
}
function wf(a, b, c, d, e) {
  for (var f = b._reactName, g = [];c !== null && c !== d; ) {
    var h = c, k = h.alternate, l = h.stateNode;
    if (k !== null && k === d)
      break;
    h.tag === 5 && l !== null && (h = l, e ? (k = Kb(c, f), k != null && g.unshift(tf(c, k, h))) : e || (k = Kb(c, f), k != null && g.push(tf(c, k, h))));
    c = c.return;
  }
  g.length !== 0 && a.push({ event: b, listeners: g });
}
function zf(a) {
  return (typeof a === "string" ? a : "" + a).replace(xf, `
`).replace(yf, "");
}
function Af(a, b, c) {
  b = zf(b);
  if (zf(a) !== b && c)
    throw Error(p2(425));
}
function Bf() {}
function Ef(a, b) {
  return a === "textarea" || a === "noscript" || typeof b.children === "string" || typeof b.children === "number" || typeof b.dangerouslySetInnerHTML === "object" && b.dangerouslySetInnerHTML !== null && b.dangerouslySetInnerHTML.__html != null;
}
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
    if (e && e.nodeType === 8)
      if (c = e.data, c === "/$") {
        if (d === 0) {
          a.removeChild(e);
          bd(b);
          return;
        }
        d--;
      } else
        c !== "$" && c !== "$?" && c !== "$!" || d++;
    c = e;
  } while (c);
  bd(b);
}
function Lf(a) {
  for (;a != null; a = a.nextSibling) {
    var b = a.nodeType;
    if (b === 1 || b === 3)
      break;
    if (b === 8) {
      b = a.data;
      if (b === "$" || b === "$!" || b === "$?")
        break;
      if (b === "/$")
        return null;
    }
  }
  return a;
}
function Mf(a) {
  a = a.previousSibling;
  for (var b = 0;a; ) {
    if (a.nodeType === 8) {
      var c = a.data;
      if (c === "$" || c === "$!" || c === "$?") {
        if (b === 0)
          return a;
        b--;
      } else
        c === "/$" && b++;
    }
    a = a.previousSibling;
  }
  return null;
}
function Wc(a) {
  var b = a[Of];
  if (b)
    return b;
  for (var c = a.parentNode;c; ) {
    if (b = c[uf] || c[Of]) {
      c = b.alternate;
      if (b.child !== null || c !== null && c.child !== null)
        for (a = Mf(a);a !== null; ) {
          if (c = a[Of])
            return c;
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
  return !a || a.tag !== 5 && a.tag !== 6 && a.tag !== 13 && a.tag !== 3 ? null : a;
}
function ue(a) {
  if (a.tag === 5 || a.tag === 6)
    return a.stateNode;
  throw Error(p2(33));
}
function Db(a) {
  return a[Pf] || null;
}
function Uf(a) {
  return { current: a };
}
function E2(a) {
  0 > Tf || (a.current = Sf[Tf], Sf[Tf] = null, Tf--);
}
function G2(a, b) {
  Tf++;
  Sf[Tf] = a.current;
  a.current = b;
}
function Yf(a, b) {
  var c = a.type.contextTypes;
  if (!c)
    return Vf;
  var d = a.stateNode;
  if (d && d.__reactInternalMemoizedUnmaskedChildContext === b)
    return d.__reactInternalMemoizedMaskedChildContext;
  var e = {}, f;
  for (f in c)
    e[f] = b[f];
  d && (a = a.stateNode, a.__reactInternalMemoizedUnmaskedChildContext = b, a.__reactInternalMemoizedMaskedChildContext = e);
  return e;
}
function Zf(a) {
  a = a.childContextTypes;
  return a !== null && a !== undefined;
}
function $f() {
  E2(Wf);
  E2(H2);
}
function ag(a, b, c) {
  if (H2.current !== Vf)
    throw Error(p2(168));
  G2(H2, b);
  G2(Wf, c);
}
function bg(a, b, c) {
  var d = a.stateNode;
  b = b.childContextTypes;
  if (typeof d.getChildContext !== "function")
    return c;
  d = d.getChildContext();
  for (var e in d)
    if (!(e in b))
      throw Error(p2(108, Ra(a) || "Unknown", e));
  return A2({}, c, d);
}
function cg(a) {
  a = (a = a.stateNode) && a.__reactInternalMemoizedMergedChildContext || Vf;
  Xf = H2.current;
  G2(H2, a);
  G2(Wf, Wf.current);
  return true;
}
function dg(a, b, c) {
  var d = a.stateNode;
  if (!d)
    throw Error(p2(169));
  c ? (a = bg(a, b, Xf), d.__reactInternalMemoizedMergedChildContext = a, E2(Wf), E2(H2), G2(H2, a)) : E2(Wf);
  G2(Wf, c);
}
function hg(a) {
  eg === null ? eg = [a] : eg.push(a);
}
function ig(a) {
  fg = true;
  hg(a);
}
function jg() {
  if (!gg && eg !== null) {
    gg = true;
    var a = 0, b = C2;
    try {
      var c = eg;
      for (C2 = 1;a < c.length; a++) {
        var d = c[a];
        do
          d = d(true);
        while (d !== null);
      }
      eg = null;
      fg = false;
    } catch (e) {
      throw eg !== null && (eg = eg.slice(a + 1)), ac(fc, jg), e;
    } finally {
      C2 = b, gg = false;
    }
  }
  return null;
}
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
  } else
    rg = 1 << f | c << e | d, sg = a;
}
function vg(a) {
  a.return !== null && (tg(a, 1), ug(a, 1, 0));
}
function wg(a) {
  for (;a === mg; )
    mg = kg[--lg], kg[lg] = null, ng = kg[--lg], kg[lg] = null;
  for (;a === qg; )
    qg = og[--pg], og[pg] = null, sg = og[--pg], og[pg] = null, rg = og[--pg], og[pg] = null;
}
function Ag(a, b) {
  var c = Bg(5, null, null, 0);
  c.elementType = "DELETED";
  c.stateNode = b;
  c.return = a;
  b = a.deletions;
  b === null ? (a.deletions = [c], a.flags |= 16) : b.push(c);
}
function Cg(a, b) {
  switch (a.tag) {
    case 5:
      var c = a.type;
      b = b.nodeType !== 1 || c.toLowerCase() !== b.nodeName.toLowerCase() ? null : b;
      return b !== null ? (a.stateNode = b, xg = a, yg = Lf(b.firstChild), true) : false;
    case 6:
      return b = a.pendingProps === "" || b.nodeType !== 3 ? null : b, b !== null ? (a.stateNode = b, xg = a, yg = null, true) : false;
    case 13:
      return b = b.nodeType !== 8 ? null : b, b !== null ? (c = qg !== null ? { id: rg, overflow: sg } : null, a.memoizedState = { dehydrated: b, treeContext: c, retryLane: 1073741824 }, c = Bg(18, null, null, 0), c.stateNode = b, c.return = a, a.child = c, xg = a, yg = null, true) : false;
    default:
      return false;
  }
}
function Dg(a) {
  return (a.mode & 1) !== 0 && (a.flags & 128) === 0;
}
function Eg(a) {
  if (I2) {
    var b = yg;
    if (b) {
      var c = b;
      if (!Cg(a, b)) {
        if (Dg(a))
          throw Error(p2(418));
        b = Lf(c.nextSibling);
        var d = xg;
        b && Cg(a, b) ? Ag(d, c) : (a.flags = a.flags & -4097 | 2, I2 = false, xg = a);
      }
    } else {
      if (Dg(a))
        throw Error(p2(418));
      a.flags = a.flags & -4097 | 2;
      I2 = false;
      xg = a;
    }
  }
}
function Fg(a) {
  for (a = a.return;a !== null && a.tag !== 5 && a.tag !== 3 && a.tag !== 13; )
    a = a.return;
  xg = a;
}
function Gg(a) {
  if (a !== xg)
    return false;
  if (!I2)
    return Fg(a), I2 = true, false;
  var b;
  (b = a.tag !== 3) && !(b = a.tag !== 5) && (b = a.type, b = b !== "head" && b !== "body" && !Ef(a.type, a.memoizedProps));
  if (b && (b = yg)) {
    if (Dg(a))
      throw Hg(), Error(p2(418));
    for (;b; )
      Ag(a, b), b = Lf(b.nextSibling);
  }
  Fg(a);
  if (a.tag === 13) {
    a = a.memoizedState;
    a = a !== null ? a.dehydrated : null;
    if (!a)
      throw Error(p2(317));
    a: {
      a = a.nextSibling;
      for (b = 0;a; ) {
        if (a.nodeType === 8) {
          var c = a.data;
          if (c === "/$") {
            if (b === 0) {
              yg = Lf(a.nextSibling);
              break a;
            }
            b--;
          } else
            c !== "$" && c !== "$!" && c !== "$?" || b++;
        }
        a = a.nextSibling;
      }
      yg = null;
    }
  } else
    yg = xg ? Lf(a.stateNode.nextSibling) : null;
  return true;
}
function Hg() {
  for (var a = yg;a; )
    a = Lf(a.nextSibling);
}
function Ig() {
  yg = xg = null;
  I2 = false;
}
function Jg(a) {
  zg === null ? zg = [a] : zg.push(a);
}
function Lg(a, b, c) {
  a = c.ref;
  if (a !== null && typeof a !== "function" && typeof a !== "object") {
    if (c._owner) {
      c = c._owner;
      if (c) {
        if (c.tag !== 1)
          throw Error(p2(309));
        var d = c.stateNode;
      }
      if (!d)
        throw Error(p2(147, a));
      var e = d, f = "" + a;
      if (b !== null && b.ref !== null && typeof b.ref === "function" && b.ref._stringRef === f)
        return b.ref;
      b = function(a) {
        var b = e.refs;
        a === null ? delete b[f] : b[f] = a;
      };
      b._stringRef = f;
      return b;
    }
    if (typeof a !== "string")
      throw Error(p2(284));
    if (!c._owner)
      throw Error(p2(290, a));
  }
  return a;
}
function Mg(a, b) {
  a = Object.prototype.toString.call(b);
  throw Error(p2(31, a === "[object Object]" ? "object with keys {" + Object.keys(b).join(", ") + "}" : a));
}
function Ng(a) {
  var b = a._init;
  return b(a._payload);
}
function Og(a) {
  function b(b, c) {
    if (a) {
      var d = b.deletions;
      d === null ? (b.deletions = [c], b.flags |= 16) : d.push(c);
    }
  }
  function c(c, d) {
    if (!a)
      return null;
    for (;d !== null; )
      b(c, d), d = d.sibling;
    return null;
  }
  function d(a, b) {
    for (a = new Map;b !== null; )
      b.key !== null ? a.set(b.key, b) : a.set(b.index, b), b = b.sibling;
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
    if (!a)
      return b.flags |= 1048576, c;
    d = b.alternate;
    if (d !== null)
      return d = d.index, d < c ? (b.flags |= 2, c) : d;
    b.flags |= 2;
    return c;
  }
  function g(b) {
    a && b.alternate === null && (b.flags |= 2);
    return b;
  }
  function h(a, b, c, d) {
    if (b === null || b.tag !== 6)
      return b = Qg(c, a.mode, d), b.return = a, b;
    b = e(b, c);
    b.return = a;
    return b;
  }
  function k(a, b, c, d) {
    var f = c.type;
    if (f === ya)
      return m(a, b, c.props.children, d, c.key);
    if (b !== null && (b.elementType === f || typeof f === "object" && f !== null && f.$$typeof === Ha && Ng(f) === b.type))
      return d = e(b, c.props), d.ref = Lg(a, b, c), d.return = a, d;
    d = Rg(c.type, c.key, c.props, null, a.mode, d);
    d.ref = Lg(a, b, c);
    d.return = a;
    return d;
  }
  function l(a, b, c, d) {
    if (b === null || b.tag !== 4 || b.stateNode.containerInfo !== c.containerInfo || b.stateNode.implementation !== c.implementation)
      return b = Sg(c, a.mode, d), b.return = a, b;
    b = e(b, c.children || []);
    b.return = a;
    return b;
  }
  function m(a, b, c, d, f) {
    if (b === null || b.tag !== 7)
      return b = Tg(c, a.mode, d, f), b.return = a, b;
    b = e(b, c);
    b.return = a;
    return b;
  }
  function q(a, b, c) {
    if (typeof b === "string" && b !== "" || typeof b === "number")
      return b = Qg("" + b, a.mode, c), b.return = a, b;
    if (typeof b === "object" && b !== null) {
      switch (b.$$typeof) {
        case va:
          return c = Rg(b.type, b.key, b.props, null, a.mode, c), c.ref = Lg(a, null, b), c.return = a, c;
        case wa:
          return b = Sg(b, a.mode, c), b.return = a, b;
        case Ha:
          var d = b._init;
          return q(a, d(b._payload), c);
      }
      if (eb(b) || Ka(b))
        return b = Tg(b, a.mode, c, null), b.return = a, b;
      Mg(a, b);
    }
    return null;
  }
  function r(a, b, c, d) {
    var e = b !== null ? b.key : null;
    if (typeof c === "string" && c !== "" || typeof c === "number")
      return e !== null ? null : h(a, b, "" + c, d);
    if (typeof c === "object" && c !== null) {
      switch (c.$$typeof) {
        case va:
          return c.key === e ? k(a, b, c, d) : null;
        case wa:
          return c.key === e ? l(a, b, c, d) : null;
        case Ha:
          return e = c._init, r(a, b, e(c._payload), d);
      }
      if (eb(c) || Ka(c))
        return e !== null ? null : m(a, b, c, d, null);
      Mg(a, c);
    }
    return null;
  }
  function y(a, b, c, d, e) {
    if (typeof d === "string" && d !== "" || typeof d === "number")
      return a = a.get(c) || null, h(b, a, "" + d, e);
    if (typeof d === "object" && d !== null) {
      switch (d.$$typeof) {
        case va:
          return a = a.get(d.key === null ? c : d.key) || null, k(b, a, d, e);
        case wa:
          return a = a.get(d.key === null ? c : d.key) || null, l(b, a, d, e);
        case Ha:
          var f = d._init;
          return y(a, b, c, f(d._payload), e);
      }
      if (eb(d) || Ka(d))
        return a = a.get(c) || null, m(b, a, d, e, null);
      Mg(b, d);
    }
    return null;
  }
  function n(e, g, h, k) {
    for (var l = null, m = null, u = g, w = g = 0, x = null;u !== null && w < h.length; w++) {
      u.index > w ? (x = u, u = null) : x = u.sibling;
      var n = r(e, u, h[w], k);
      if (n === null) {
        u === null && (u = x);
        break;
      }
      a && u && n.alternate === null && b(e, u);
      g = f(n, g, w);
      m === null ? l = n : m.sibling = n;
      m = n;
      u = x;
    }
    if (w === h.length)
      return c(e, u), I2 && tg(e, w), l;
    if (u === null) {
      for (;w < h.length; w++)
        u = q(e, h[w], k), u !== null && (g = f(u, g, w), m === null ? l = u : m.sibling = u, m = u);
      I2 && tg(e, w);
      return l;
    }
    for (u = d(e, u);w < h.length; w++)
      x = y(u, e, w, h[w], k), x !== null && (a && x.alternate !== null && u.delete(x.key === null ? w : x.key), g = f(x, g, w), m === null ? l = x : m.sibling = x, m = x);
    a && u.forEach(function(a) {
      return b(e, a);
    });
    I2 && tg(e, w);
    return l;
  }
  function t(e, g, h, k) {
    var l = Ka(h);
    if (typeof l !== "function")
      throw Error(p2(150));
    h = l.call(h);
    if (h == null)
      throw Error(p2(151));
    for (var u = l = null, m = g, w = g = 0, x = null, n = h.next();m !== null && !n.done; w++, n = h.next()) {
      m.index > w ? (x = m, m = null) : x = m.sibling;
      var t = r(e, m, n.value, k);
      if (t === null) {
        m === null && (m = x);
        break;
      }
      a && m && t.alternate === null && b(e, m);
      g = f(t, g, w);
      u === null ? l = t : u.sibling = t;
      u = t;
      m = x;
    }
    if (n.done)
      return c(e, m), I2 && tg(e, w), l;
    if (m === null) {
      for (;!n.done; w++, n = h.next())
        n = q(e, n.value, k), n !== null && (g = f(n, g, w), u === null ? l = n : u.sibling = n, u = n);
      I2 && tg(e, w);
      return l;
    }
    for (m = d(e, m);!n.done; w++, n = h.next())
      n = y(m, e, w, n.value, k), n !== null && (a && n.alternate !== null && m.delete(n.key === null ? w : n.key), g = f(n, g, w), u === null ? l = n : u.sibling = n, u = n);
    a && m.forEach(function(a) {
      return b(e, a);
    });
    I2 && tg(e, w);
    return l;
  }
  function J(a, d, f, h) {
    typeof f === "object" && f !== null && f.type === ya && f.key === null && (f = f.props.children);
    if (typeof f === "object" && f !== null) {
      switch (f.$$typeof) {
        case va:
          a: {
            for (var k = f.key, l = d;l !== null; ) {
              if (l.key === k) {
                k = f.type;
                if (k === ya) {
                  if (l.tag === 7) {
                    c(a, l.sibling);
                    d = e(l, f.props.children);
                    d.return = a;
                    a = d;
                    break a;
                  }
                } else if (l.elementType === k || typeof k === "object" && k !== null && k.$$typeof === Ha && Ng(k) === l.type) {
                  c(a, l.sibling);
                  d = e(l, f.props);
                  d.ref = Lg(a, l, f);
                  d.return = a;
                  a = d;
                  break a;
                }
                c(a, l);
                break;
              } else
                b(a, l);
              l = l.sibling;
            }
            f.type === ya ? (d = Tg(f.props.children, a.mode, h, f.key), d.return = a, a = d) : (h = Rg(f.type, f.key, f.props, null, a.mode, h), h.ref = Lg(a, d, f), h.return = a, a = h);
          }
          return g(a);
        case wa:
          a: {
            for (l = f.key;d !== null; ) {
              if (d.key === l)
                if (d.tag === 4 && d.stateNode.containerInfo === f.containerInfo && d.stateNode.implementation === f.implementation) {
                  c(a, d.sibling);
                  d = e(d, f.children || []);
                  d.return = a;
                  a = d;
                  break a;
                } else {
                  c(a, d);
                  break;
                }
              else
                b(a, d);
              d = d.sibling;
            }
            d = Sg(f, a.mode, h);
            d.return = a;
            a = d;
          }
          return g(a);
        case Ha:
          return l = f._init, J(a, d, l(f._payload), h);
      }
      if (eb(f))
        return n(a, d, f, h);
      if (Ka(f))
        return t(a, d, f, h);
      Mg(a, f);
    }
    return typeof f === "string" && f !== "" || typeof f === "number" ? (f = "" + f, d !== null && d.tag === 6 ? (c(a, d.sibling), d = e(d, f), d.return = a, a = d) : (c(a, d), d = Qg(f, a.mode, h), d.return = a, a = d), g(a)) : c(a, d);
  }
  return J;
}
function $g() {
  Zg = Yg = Xg = null;
}
function ah(a) {
  var b = Wg.current;
  E2(Wg);
  a._currentValue = b;
}
function bh(a, b, c) {
  for (;a !== null; ) {
    var d = a.alternate;
    (a.childLanes & b) !== b ? (a.childLanes |= b, d !== null && (d.childLanes |= b)) : d !== null && (d.childLanes & b) !== b && (d.childLanes |= b);
    if (a === c)
      break;
    a = a.return;
  }
}
function ch(a, b) {
  Xg = a;
  Zg = Yg = null;
  a = a.dependencies;
  a !== null && a.firstContext !== null && ((a.lanes & b) !== 0 && (dh = true), a.firstContext = null);
}
function eh(a) {
  var b = a._currentValue;
  if (Zg !== a)
    if (a = { context: a, memoizedValue: b, next: null }, Yg === null) {
      if (Xg === null)
        throw Error(p2(308));
      Yg = a;
      Xg.dependencies = { lanes: 0, firstContext: a };
    } else
      Yg = Yg.next = a;
  return b;
}
function gh(a) {
  fh === null ? fh = [a] : fh.push(a);
}
function hh(a, b, c, d) {
  var e = b.interleaved;
  e === null ? (c.next = c, gh(b)) : (c.next = e.next, e.next = c);
  b.interleaved = c;
  return ih(a, d);
}
function ih(a, b) {
  a.lanes |= b;
  var c = a.alternate;
  c !== null && (c.lanes |= b);
  c = a;
  for (a = a.return;a !== null; )
    a.childLanes |= b, c = a.alternate, c !== null && (c.childLanes |= b), c = a, a = a.return;
  return c.tag === 3 ? c.stateNode : null;
}
function kh(a) {
  a.updateQueue = { baseState: a.memoizedState, firstBaseUpdate: null, lastBaseUpdate: null, shared: { pending: null, interleaved: null, lanes: 0 }, effects: null };
}
function lh(a, b) {
  a = a.updateQueue;
  b.updateQueue === a && (b.updateQueue = { baseState: a.baseState, firstBaseUpdate: a.firstBaseUpdate, lastBaseUpdate: a.lastBaseUpdate, shared: a.shared, effects: a.effects });
}
function mh(a, b) {
  return { eventTime: a, lane: b, tag: 0, payload: null, callback: null, next: null };
}
function nh(a, b, c) {
  var d = a.updateQueue;
  if (d === null)
    return null;
  d = d.shared;
  if ((K2 & 2) !== 0) {
    var e = d.pending;
    e === null ? b.next = b : (b.next = e.next, e.next = b);
    d.pending = b;
    return ih(a, c);
  }
  e = d.interleaved;
  e === null ? (b.next = b, gh(d)) : (b.next = e.next, e.next = b);
  d.interleaved = b;
  return ih(a, c);
}
function oh(a, b, c) {
  b = b.updateQueue;
  if (b !== null && (b = b.shared, (c & 4194240) !== 0)) {
    var d = b.lanes;
    d &= a.pendingLanes;
    c |= d;
    b.lanes = c;
    Cc(a, c);
  }
}
function ph(a, b) {
  var c = a.updateQueue, d = a.alternate;
  if (d !== null && (d = d.updateQueue, c === d)) {
    var e = null, f = null;
    c = c.firstBaseUpdate;
    if (c !== null) {
      do {
        var g = { eventTime: c.eventTime, lane: c.lane, tag: c.tag, payload: c.payload, callback: c.callback, next: null };
        f === null ? e = f = g : f = f.next = g;
        c = c.next;
      } while (c !== null);
      f === null ? e = f = b : f = f.next = b;
    } else
      e = f = b;
    c = { baseState: d.baseState, firstBaseUpdate: e, lastBaseUpdate: f, shared: d.shared, effects: d.effects };
    a.updateQueue = c;
    return;
  }
  a = c.lastBaseUpdate;
  a === null ? c.firstBaseUpdate = b : a.next = b;
  c.lastBaseUpdate = b;
}
function qh(a, b, c, d) {
  var e = a.updateQueue;
  jh = false;
  var f = e.firstBaseUpdate, g = e.lastBaseUpdate, h = e.shared.pending;
  if (h !== null) {
    e.shared.pending = null;
    var k = h, l = k.next;
    k.next = null;
    g === null ? f = l : g.next = l;
    g = k;
    var m = a.alternate;
    m !== null && (m = m.updateQueue, h = m.lastBaseUpdate, h !== g && (h === null ? m.firstBaseUpdate = l : h.next = l, m.lastBaseUpdate = k));
  }
  if (f !== null) {
    var q = e.baseState;
    g = 0;
    m = l = k = null;
    h = f;
    do {
      var r = h.lane, y = h.eventTime;
      if ((d & r) === r) {
        m !== null && (m = m.next = {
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
              if (typeof n === "function") {
                q = n.call(y, q, r);
                break a;
              }
              q = n;
              break a;
            case 3:
              n.flags = n.flags & -65537 | 128;
            case 0:
              n = t.payload;
              r = typeof n === "function" ? n.call(y, q, r) : n;
              if (r === null || r === undefined)
                break a;
              q = A2({}, q, r);
              break a;
            case 2:
              jh = true;
          }
        }
        h.callback !== null && h.lane !== 0 && (a.flags |= 64, r = e.effects, r === null ? e.effects = [h] : r.push(h));
      } else
        y = { eventTime: y, lane: r, tag: h.tag, payload: h.payload, callback: h.callback, next: null }, m === null ? (l = m = y, k = q) : m = m.next = y, g |= r;
      h = h.next;
      if (h === null)
        if (h = e.shared.pending, h === null)
          break;
        else
          r = h, h = r.next, r.next = null, e.lastBaseUpdate = r, e.shared.pending = null;
    } while (1);
    m === null && (k = q);
    e.baseState = k;
    e.firstBaseUpdate = l;
    e.lastBaseUpdate = m;
    b = e.shared.interleaved;
    if (b !== null) {
      e = b;
      do
        g |= e.lane, e = e.next;
      while (e !== b);
    } else
      f === null && (e.shared.lanes = 0);
    rh |= g;
    a.lanes = g;
    a.memoizedState = q;
  }
}
function sh(a, b, c) {
  a = b.effects;
  b.effects = null;
  if (a !== null)
    for (b = 0;b < a.length; b++) {
      var d = a[b], e = d.callback;
      if (e !== null) {
        d.callback = null;
        d = c;
        if (typeof e !== "function")
          throw Error(p2(191, e));
        e.call(d);
      }
    }
}
function xh(a) {
  if (a === th)
    throw Error(p2(174));
  return a;
}
function yh(a, b) {
  G2(wh, b);
  G2(vh, a);
  G2(uh, th);
  a = b.nodeType;
  switch (a) {
    case 9:
    case 11:
      b = (b = b.documentElement) ? b.namespaceURI : lb(null, "");
      break;
    default:
      a = a === 8 ? b.parentNode : b, b = a.namespaceURI || null, a = a.tagName, b = lb(b, a);
  }
  E2(uh);
  G2(uh, b);
}
function zh() {
  E2(uh);
  E2(vh);
  E2(wh);
}
function Ah(a) {
  xh(wh.current);
  var b = xh(uh.current);
  var c = lb(b, a.type);
  b !== c && (G2(vh, a), G2(uh, c));
}
function Bh(a) {
  vh.current === a && (E2(uh), E2(vh));
}
function Ch(a) {
  for (var b = a;b !== null; ) {
    if (b.tag === 13) {
      var c = b.memoizedState;
      if (c !== null && (c = c.dehydrated, c === null || c.data === "$?" || c.data === "$!"))
        return b;
    } else if (b.tag === 19 && b.memoizedProps.revealOrder !== undefined) {
      if ((b.flags & 128) !== 0)
        return b;
    } else if (b.child !== null) {
      b.child.return = b;
      b = b.child;
      continue;
    }
    if (b === a)
      break;
    for (;b.sibling === null; ) {
      if (b.return === null || b.return === a)
        return null;
      b = b.return;
    }
    b.sibling.return = b.return;
    b = b.sibling;
  }
  return null;
}
function Eh() {
  for (var a = 0;a < Dh.length; a++)
    Dh[a]._workInProgressVersionPrimary = null;
  Dh.length = 0;
}
function P2() {
  throw Error(p2(321));
}
function Mh(a, b) {
  if (b === null)
    return false;
  for (var c = 0;c < b.length && c < a.length; c++)
    if (!He(a[c], b[c]))
      return false;
  return true;
}
function Nh(a, b, c, d, e, f) {
  Hh = f;
  M2 = b;
  b.memoizedState = null;
  b.updateQueue = null;
  b.lanes = 0;
  Fh.current = a === null || a.memoizedState === null ? Oh : Ph;
  a = c(d, e);
  if (Jh) {
    f = 0;
    do {
      Jh = false;
      Kh = 0;
      if (25 <= f)
        throw Error(p2(301));
      f += 1;
      O2 = N2 = null;
      b.updateQueue = null;
      Fh.current = Qh;
      a = c(d, e);
    } while (Jh);
  }
  Fh.current = Rh;
  b = N2 !== null && N2.next !== null;
  Hh = 0;
  O2 = N2 = M2 = null;
  Ih = false;
  if (b)
    throw Error(p2(300));
  return a;
}
function Sh() {
  var a = Kh !== 0;
  Kh = 0;
  return a;
}
function Th() {
  var a = { memoizedState: null, baseState: null, baseQueue: null, queue: null, next: null };
  O2 === null ? M2.memoizedState = O2 = a : O2 = O2.next = a;
  return O2;
}
function Uh() {
  if (N2 === null) {
    var a = M2.alternate;
    a = a !== null ? a.memoizedState : null;
  } else
    a = N2.next;
  var b = O2 === null ? M2.memoizedState : O2.next;
  if (b !== null)
    O2 = b, N2 = a;
  else {
    if (a === null)
      throw Error(p2(310));
    N2 = a;
    a = { memoizedState: N2.memoizedState, baseState: N2.baseState, baseQueue: N2.baseQueue, queue: N2.queue, next: null };
    O2 === null ? M2.memoizedState = O2 = a : O2 = O2.next = a;
  }
  return O2;
}
function Vh(a, b) {
  return typeof b === "function" ? b(a) : b;
}
function Wh(a) {
  var b = Uh(), c = b.queue;
  if (c === null)
    throw Error(p2(311));
  c.lastRenderedReducer = a;
  var d = N2, e = d.baseQueue, f = c.pending;
  if (f !== null) {
    if (e !== null) {
      var g = e.next;
      e.next = f.next;
      f.next = g;
    }
    d.baseQueue = e = f;
    c.pending = null;
  }
  if (e !== null) {
    f = e.next;
    d = d.baseState;
    var h = g = null, k = null, l = f;
    do {
      var m = l.lane;
      if ((Hh & m) === m)
        k !== null && (k = k.next = { lane: 0, action: l.action, hasEagerState: l.hasEagerState, eagerState: l.eagerState, next: null }), d = l.hasEagerState ? l.eagerState : a(d, l.action);
      else {
        var q = {
          lane: m,
          action: l.action,
          hasEagerState: l.hasEagerState,
          eagerState: l.eagerState,
          next: null
        };
        k === null ? (h = k = q, g = d) : k = k.next = q;
        M2.lanes |= m;
        rh |= m;
      }
      l = l.next;
    } while (l !== null && l !== f);
    k === null ? g = d : k.next = h;
    He(d, b.memoizedState) || (dh = true);
    b.memoizedState = d;
    b.baseState = g;
    b.baseQueue = k;
    c.lastRenderedState = d;
  }
  a = c.interleaved;
  if (a !== null) {
    e = a;
    do
      f = e.lane, M2.lanes |= f, rh |= f, e = e.next;
    while (e !== a);
  } else
    e === null && (c.lanes = 0);
  return [b.memoizedState, c.dispatch];
}
function Xh(a) {
  var b = Uh(), c = b.queue;
  if (c === null)
    throw Error(p2(311));
  c.lastRenderedReducer = a;
  var { dispatch: d, pending: e } = c, f = b.memoizedState;
  if (e !== null) {
    c.pending = null;
    var g = e = e.next;
    do
      f = a(f, g.action), g = g.next;
    while (g !== e);
    He(f, b.memoizedState) || (dh = true);
    b.memoizedState = f;
    b.baseQueue === null && (b.baseState = f);
    c.lastRenderedState = f;
  }
  return [f, d];
}
function Yh() {}
function Zh(a, b) {
  var c = M2, d = Uh(), e = b(), f = !He(d.memoizedState, e);
  f && (d.memoizedState = e, dh = true);
  d = d.queue;
  $h(ai.bind(null, c, d, a), [a]);
  if (d.getSnapshot !== b || f || O2 !== null && O2.memoizedState.tag & 1) {
    c.flags |= 2048;
    bi(9, ci.bind(null, c, d, e, b), undefined, null);
    if (Q2 === null)
      throw Error(p2(349));
    (Hh & 30) !== 0 || di(c, b, e);
  }
  return e;
}
function di(a, b, c) {
  a.flags |= 16384;
  a = { getSnapshot: b, value: c };
  b = M2.updateQueue;
  b === null ? (b = { lastEffect: null, stores: null }, M2.updateQueue = b, b.stores = [a]) : (c = b.stores, c === null ? b.stores = [a] : c.push(a));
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
    return true;
  }
}
function fi(a) {
  var b = ih(a, 1);
  b !== null && gi(b, a, 1, -1);
}
function hi(a) {
  var b = Th();
  typeof a === "function" && (a = a());
  b.memoizedState = b.baseState = a;
  a = { pending: null, interleaved: null, lanes: 0, dispatch: null, lastRenderedReducer: Vh, lastRenderedState: a };
  b.queue = a;
  a = a.dispatch = ii.bind(null, M2, a);
  return [b.memoizedState, a];
}
function bi(a, b, c, d) {
  a = { tag: a, create: b, destroy: c, deps: d, next: null };
  b = M2.updateQueue;
  b === null ? (b = { lastEffect: null, stores: null }, M2.updateQueue = b, b.lastEffect = a.next = a) : (c = b.lastEffect, c === null ? b.lastEffect = a.next = a : (d = c.next, c.next = a, a.next = d, b.lastEffect = a));
  return a;
}
function ji() {
  return Uh().memoizedState;
}
function ki(a, b, c, d) {
  var e = Th();
  M2.flags |= a;
  e.memoizedState = bi(1 | b, c, undefined, d === undefined ? null : d);
}
function li(a, b, c, d) {
  var e = Uh();
  d = d === undefined ? null : d;
  var f = undefined;
  if (N2 !== null) {
    var g = N2.memoizedState;
    f = g.destroy;
    if (d !== null && Mh(d, g.deps)) {
      e.memoizedState = bi(b, c, f, d);
      return;
    }
  }
  M2.flags |= a;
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
  if (typeof b === "function")
    return a = a(), b(a), function() {
      b(null);
    };
  if (b !== null && b !== undefined)
    return a = a(), b.current = a, function() {
      b.current = null;
    };
}
function qi(a, b, c) {
  c = c !== null && c !== undefined ? c.concat([a]) : null;
  return li(4, 4, pi.bind(null, b, a), c);
}
function ri() {}
function si(a, b) {
  var c = Uh();
  b = b === undefined ? null : b;
  var d = c.memoizedState;
  if (d !== null && b !== null && Mh(b, d[1]))
    return d[0];
  c.memoizedState = [a, b];
  return a;
}
function ti(a, b) {
  var c = Uh();
  b = b === undefined ? null : b;
  var d = c.memoizedState;
  if (d !== null && b !== null && Mh(b, d[1]))
    return d[0];
  a = a();
  c.memoizedState = [a, b];
  return a;
}
function ui(a, b, c) {
  if ((Hh & 21) === 0)
    return a.baseState && (a.baseState = false, dh = true), a.memoizedState = c;
  He(c, b) || (c = yc(), M2.lanes |= c, rh |= c, a.baseState = true);
  return b;
}
function vi(a, b) {
  var c = C2;
  C2 = c !== 0 && 4 > c ? c : 4;
  a(true);
  var d = Gh.transition;
  Gh.transition = {};
  try {
    a(false), b();
  } finally {
    C2 = c, Gh.transition = d;
  }
}
function wi() {
  return Uh().memoizedState;
}
function xi(a, b, c) {
  var d = yi(a);
  c = { lane: d, action: c, hasEagerState: false, eagerState: null, next: null };
  if (zi(a))
    Ai(b, c);
  else if (c = hh(a, b, c, d), c !== null) {
    var e = R2();
    gi(c, a, d, e);
    Bi(c, b, d);
  }
}
function ii(a, b, c) {
  var d = yi(a), e = { lane: d, action: c, hasEagerState: false, eagerState: null, next: null };
  if (zi(a))
    Ai(b, e);
  else {
    var f = a.alternate;
    if (a.lanes === 0 && (f === null || f.lanes === 0) && (f = b.lastRenderedReducer, f !== null))
      try {
        var g = b.lastRenderedState, h = f(g, c);
        e.hasEagerState = true;
        e.eagerState = h;
        if (He(h, g)) {
          var k = b.interleaved;
          k === null ? (e.next = e, gh(b)) : (e.next = k.next, k.next = e);
          b.interleaved = e;
          return;
        }
      } catch (l) {} finally {}
    c = hh(a, b, e, d);
    c !== null && (e = R2(), gi(c, a, d, e), Bi(c, b, d));
  }
}
function zi(a) {
  var b = a.alternate;
  return a === M2 || b !== null && b === M2;
}
function Ai(a, b) {
  Jh = Ih = true;
  var c = a.pending;
  c === null ? b.next = b : (b.next = c.next, c.next = b);
  a.pending = b;
}
function Bi(a, b, c) {
  if ((c & 4194240) !== 0) {
    var d = b.lanes;
    d &= a.pendingLanes;
    c |= d;
    b.lanes = c;
    Cc(a, c);
  }
}
function Ci(a, b) {
  if (a && a.defaultProps) {
    b = A2({}, b);
    a = a.defaultProps;
    for (var c in a)
      b[c] === undefined && (b[c] = a[c]);
    return b;
  }
  return b;
}
function Di(a, b, c, d) {
  b = a.memoizedState;
  c = c(d, b);
  c = c === null || c === undefined ? b : A2({}, b, c);
  a.memoizedState = c;
  a.lanes === 0 && (a.updateQueue.baseState = c);
}
function Fi(a, b, c, d, e, f, g) {
  a = a.stateNode;
  return typeof a.shouldComponentUpdate === "function" ? a.shouldComponentUpdate(d, f, g) : b.prototype && b.prototype.isPureReactComponent ? !Ie(c, d) || !Ie(e, f) : true;
}
function Gi(a, b, c) {
  var d = false, e = Vf;
  var f = b.contextType;
  typeof f === "object" && f !== null ? f = eh(f) : (e = Zf(b) ? Xf : H2.current, d = b.contextTypes, f = (d = d !== null && d !== undefined) ? Yf(a, e) : Vf);
  b = new b(c, f);
  a.memoizedState = b.state !== null && b.state !== undefined ? b.state : null;
  b.updater = Ei;
  a.stateNode = b;
  b._reactInternals = a;
  d && (a = a.stateNode, a.__reactInternalMemoizedUnmaskedChildContext = e, a.__reactInternalMemoizedMaskedChildContext = f);
  return b;
}
function Hi(a, b, c, d) {
  a = b.state;
  typeof b.componentWillReceiveProps === "function" && b.componentWillReceiveProps(c, d);
  typeof b.UNSAFE_componentWillReceiveProps === "function" && b.UNSAFE_componentWillReceiveProps(c, d);
  b.state !== a && Ei.enqueueReplaceState(b, b.state, null);
}
function Ii(a, b, c, d) {
  var e = a.stateNode;
  e.props = c;
  e.state = a.memoizedState;
  e.refs = {};
  kh(a);
  var f = b.contextType;
  typeof f === "object" && f !== null ? e.context = eh(f) : (f = Zf(b) ? Xf : H2.current, e.context = Yf(a, f));
  e.state = a.memoizedState;
  f = b.getDerivedStateFromProps;
  typeof f === "function" && (Di(a, b, f, c), e.state = a.memoizedState);
  typeof b.getDerivedStateFromProps === "function" || typeof e.getSnapshotBeforeUpdate === "function" || typeof e.UNSAFE_componentWillMount !== "function" && typeof e.componentWillMount !== "function" || (b = e.state, typeof e.componentWillMount === "function" && e.componentWillMount(), typeof e.UNSAFE_componentWillMount === "function" && e.UNSAFE_componentWillMount(), b !== e.state && Ei.enqueueReplaceState(e, e.state, null), qh(a, c, e, d), e.state = a.memoizedState);
  typeof e.componentDidMount === "function" && (a.flags |= 4194308);
}
function Ji(a, b) {
  try {
    var c = "", d = b;
    do
      c += Pa(d), d = d.return;
    while (d);
    var e = c;
  } catch (f) {
    e = `
Error generating stack: ` + f.message + `
` + f.stack;
  }
  return { value: a, source: b, stack: e, digest: null };
}
function Ki(a, b, c) {
  return { value: a, source: null, stack: c != null ? c : null, digest: b != null ? b : null };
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
function Ni(a, b, c) {
  c = mh(-1, c);
  c.tag = 3;
  c.payload = { element: null };
  var d = b.value;
  c.callback = function() {
    Oi || (Oi = true, Pi = d);
    Li(a, b);
  };
  return c;
}
function Qi(a, b, c) {
  c = mh(-1, c);
  c.tag = 3;
  var d = a.type.getDerivedStateFromError;
  if (typeof d === "function") {
    var e = b.value;
    c.payload = function() {
      return d(e);
    };
    c.callback = function() {
      Li(a, b);
    };
  }
  var f = a.stateNode;
  f !== null && typeof f.componentDidCatch === "function" && (c.callback = function() {
    Li(a, b);
    typeof d !== "function" && (Ri === null ? Ri = new Set([this]) : Ri.add(this));
    var c = b.stack;
    this.componentDidCatch(b.value, { componentStack: c !== null ? c : "" });
  });
  return c;
}
function Si(a, b, c) {
  var d = a.pingCache;
  if (d === null) {
    d = a.pingCache = new Mi;
    var e = new Set;
    d.set(b, e);
  } else
    e = d.get(b), e === undefined && (e = new Set, d.set(b, e));
  e.has(c) || (e.add(c), a = Ti.bind(null, a, b, c), b.then(a, a));
}
function Ui(a) {
  do {
    var b;
    if (b = a.tag === 13)
      b = a.memoizedState, b = b !== null ? b.dehydrated !== null ? true : false : true;
    if (b)
      return a;
    a = a.return;
  } while (a !== null);
  return null;
}
function Vi(a, b, c, d, e) {
  if ((a.mode & 1) === 0)
    return a === b ? a.flags |= 65536 : (a.flags |= 128, c.flags |= 131072, c.flags &= -52805, c.tag === 1 && (c.alternate === null ? c.tag = 17 : (b = mh(-1, 1), b.tag = 2, nh(c, b, 1))), c.lanes |= 1), a;
  a.flags |= 65536;
  a.lanes = e;
  return a;
}
function Xi(a, b, c, d) {
  b.child = a === null ? Vg(b, null, c, d) : Ug(b, a.child, c, d);
}
function Yi(a, b, c, d, e) {
  c = c.render;
  var f = b.ref;
  ch(b, e);
  d = Nh(a, b, c, d, f, e);
  c = Sh();
  if (a !== null && !dh)
    return b.updateQueue = a.updateQueue, b.flags &= -2053, a.lanes &= ~e, Zi(a, b, e);
  I2 && c && vg(b);
  b.flags |= 1;
  Xi(a, b, d, e);
  return b.child;
}
function $i(a, b, c, d, e) {
  if (a === null) {
    var f = c.type;
    if (typeof f === "function" && !aj(f) && f.defaultProps === undefined && c.compare === null && c.defaultProps === undefined)
      return b.tag = 15, b.type = f, bj(a, b, f, d, e);
    a = Rg(c.type, null, d, b, b.mode, e);
    a.ref = b.ref;
    a.return = b;
    return b.child = a;
  }
  f = a.child;
  if ((a.lanes & e) === 0) {
    var g = f.memoizedProps;
    c = c.compare;
    c = c !== null ? c : Ie;
    if (c(g, d) && a.ref === b.ref)
      return Zi(a, b, e);
  }
  b.flags |= 1;
  a = Pg(f, d);
  a.ref = b.ref;
  a.return = b;
  return b.child = a;
}
function bj(a, b, c, d, e) {
  if (a !== null) {
    var f = a.memoizedProps;
    if (Ie(f, d) && a.ref === b.ref)
      if (dh = false, b.pendingProps = d = f, (a.lanes & e) !== 0)
        (a.flags & 131072) !== 0 && (dh = true);
      else
        return b.lanes = a.lanes, Zi(a, b, e);
  }
  return cj(a, b, c, d, e);
}
function dj(a, b, c) {
  var d = b.pendingProps, e = d.children, f = a !== null ? a.memoizedState : null;
  if (d.mode === "hidden")
    if ((b.mode & 1) === 0)
      b.memoizedState = { baseLanes: 0, cachePool: null, transitions: null }, G2(ej, fj), fj |= c;
    else {
      if ((c & 1073741824) === 0)
        return a = f !== null ? f.baseLanes | c : c, b.lanes = b.childLanes = 1073741824, b.memoizedState = { baseLanes: a, cachePool: null, transitions: null }, b.updateQueue = null, G2(ej, fj), fj |= a, null;
      b.memoizedState = { baseLanes: 0, cachePool: null, transitions: null };
      d = f !== null ? f.baseLanes : c;
      G2(ej, fj);
      fj |= d;
    }
  else
    f !== null ? (d = f.baseLanes | c, b.memoizedState = null) : d = c, G2(ej, fj), fj |= d;
  Xi(a, b, e, c);
  return b.child;
}
function gj(a, b) {
  var c = b.ref;
  if (a === null && c !== null || a !== null && a.ref !== c)
    b.flags |= 512, b.flags |= 2097152;
}
function cj(a, b, c, d, e) {
  var f = Zf(c) ? Xf : H2.current;
  f = Yf(b, f);
  ch(b, e);
  c = Nh(a, b, c, d, f, e);
  d = Sh();
  if (a !== null && !dh)
    return b.updateQueue = a.updateQueue, b.flags &= -2053, a.lanes &= ~e, Zi(a, b, e);
  I2 && d && vg(b);
  b.flags |= 1;
  Xi(a, b, c, e);
  return b.child;
}
function hj(a, b, c, d, e) {
  if (Zf(c)) {
    var f = true;
    cg(b);
  } else
    f = false;
  ch(b, e);
  if (b.stateNode === null)
    ij(a, b), Gi(b, c, d), Ii(b, c, d, e), d = true;
  else if (a === null) {
    var { stateNode: g, memoizedProps: h } = b;
    g.props = h;
    var k = g.context, l = c.contextType;
    typeof l === "object" && l !== null ? l = eh(l) : (l = Zf(c) ? Xf : H2.current, l = Yf(b, l));
    var m = c.getDerivedStateFromProps, q = typeof m === "function" || typeof g.getSnapshotBeforeUpdate === "function";
    q || typeof g.UNSAFE_componentWillReceiveProps !== "function" && typeof g.componentWillReceiveProps !== "function" || (h !== d || k !== l) && Hi(b, g, d, l);
    jh = false;
    var r = b.memoizedState;
    g.state = r;
    qh(b, d, g, e);
    k = b.memoizedState;
    h !== d || r !== k || Wf.current || jh ? (typeof m === "function" && (Di(b, c, m, d), k = b.memoizedState), (h = jh || Fi(b, c, h, d, r, k, l)) ? (q || typeof g.UNSAFE_componentWillMount !== "function" && typeof g.componentWillMount !== "function" || (typeof g.componentWillMount === "function" && g.componentWillMount(), typeof g.UNSAFE_componentWillMount === "function" && g.UNSAFE_componentWillMount()), typeof g.componentDidMount === "function" && (b.flags |= 4194308)) : (typeof g.componentDidMount === "function" && (b.flags |= 4194308), b.memoizedProps = d, b.memoizedState = k), g.props = d, g.state = k, g.context = l, d = h) : (typeof g.componentDidMount === "function" && (b.flags |= 4194308), d = false);
  } else {
    g = b.stateNode;
    lh(a, b);
    h = b.memoizedProps;
    l = b.type === b.elementType ? h : Ci(b.type, h);
    g.props = l;
    q = b.pendingProps;
    r = g.context;
    k = c.contextType;
    typeof k === "object" && k !== null ? k = eh(k) : (k = Zf(c) ? Xf : H2.current, k = Yf(b, k));
    var y = c.getDerivedStateFromProps;
    (m = typeof y === "function" || typeof g.getSnapshotBeforeUpdate === "function") || typeof g.UNSAFE_componentWillReceiveProps !== "function" && typeof g.componentWillReceiveProps !== "function" || (h !== q || r !== k) && Hi(b, g, d, k);
    jh = false;
    r = b.memoizedState;
    g.state = r;
    qh(b, d, g, e);
    var n = b.memoizedState;
    h !== q || r !== n || Wf.current || jh ? (typeof y === "function" && (Di(b, c, y, d), n = b.memoizedState), (l = jh || Fi(b, c, l, d, r, n, k) || false) ? (m || typeof g.UNSAFE_componentWillUpdate !== "function" && typeof g.componentWillUpdate !== "function" || (typeof g.componentWillUpdate === "function" && g.componentWillUpdate(d, n, k), typeof g.UNSAFE_componentWillUpdate === "function" && g.UNSAFE_componentWillUpdate(d, n, k)), typeof g.componentDidUpdate === "function" && (b.flags |= 4), typeof g.getSnapshotBeforeUpdate === "function" && (b.flags |= 1024)) : (typeof g.componentDidUpdate !== "function" || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 4), typeof g.getSnapshotBeforeUpdate !== "function" || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 1024), b.memoizedProps = d, b.memoizedState = n), g.props = d, g.state = n, g.context = k, d = l) : (typeof g.componentDidUpdate !== "function" || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 4), typeof g.getSnapshotBeforeUpdate !== "function" || h === a.memoizedProps && r === a.memoizedState || (b.flags |= 1024), d = false);
  }
  return jj(a, b, c, d, f, e);
}
function jj(a, b, c, d, e, f) {
  gj(a, b);
  var g = (b.flags & 128) !== 0;
  if (!d && !g)
    return e && dg(b, c, false), Zi(a, b, f);
  d = b.stateNode;
  Wi.current = b;
  var h = g && typeof c.getDerivedStateFromError !== "function" ? null : d.render();
  b.flags |= 1;
  a !== null && g ? (b.child = Ug(b, a.child, null, f), b.child = Ug(b, null, h, f)) : Xi(a, b, h, f);
  b.memoizedState = d.state;
  e && dg(b, c, true);
  return b.child;
}
function kj(a) {
  var b = a.stateNode;
  b.pendingContext ? ag(a, b.pendingContext, b.pendingContext !== b.context) : b.context && ag(a, b.context, false);
  yh(a, b.containerInfo);
}
function lj(a, b, c, d, e) {
  Ig();
  Jg(e);
  b.flags |= 256;
  Xi(a, b, c, d);
  return b.child;
}
function nj(a) {
  return { baseLanes: a, cachePool: null, transitions: null };
}
function oj(a, b, c) {
  var d = b.pendingProps, e = L2.current, f = false, g = (b.flags & 128) !== 0, h;
  (h = g) || (h = a !== null && a.memoizedState === null ? false : (e & 2) !== 0);
  if (h)
    f = true, b.flags &= -129;
  else if (a === null || a.memoizedState !== null)
    e |= 1;
  G2(L2, e & 1);
  if (a === null) {
    Eg(b);
    a = b.memoizedState;
    if (a !== null && (a = a.dehydrated, a !== null))
      return (b.mode & 1) === 0 ? b.lanes = 1 : a.data === "$!" ? b.lanes = 8 : b.lanes = 1073741824, null;
    g = d.children;
    a = d.fallback;
    return f ? (d = b.mode, f = b.child, g = { mode: "hidden", children: g }, (d & 1) === 0 && f !== null ? (f.childLanes = 0, f.pendingProps = g) : f = pj(g, d, 0, null), a = Tg(a, d, c, null), f.return = b, a.return = b, f.sibling = a, b.child = f, b.child.memoizedState = nj(c), b.memoizedState = mj, a) : qj(b, g);
  }
  e = a.memoizedState;
  if (e !== null && (h = e.dehydrated, h !== null))
    return rj(a, b, g, d, h, e, c);
  if (f) {
    f = d.fallback;
    g = b.mode;
    e = a.child;
    h = e.sibling;
    var k = { mode: "hidden", children: d.children };
    (g & 1) === 0 && b.child !== e ? (d = b.child, d.childLanes = 0, d.pendingProps = k, b.deletions = null) : (d = Pg(e, k), d.subtreeFlags = e.subtreeFlags & 14680064);
    h !== null ? f = Pg(h, f) : (f = Tg(f, g, c, null), f.flags |= 2);
    f.return = b;
    d.return = b;
    d.sibling = f;
    b.child = d;
    d = f;
    f = b.child;
    g = a.child.memoizedState;
    g = g === null ? nj(c) : { baseLanes: g.baseLanes | c, cachePool: null, transitions: g.transitions };
    f.memoizedState = g;
    f.childLanes = a.childLanes & ~c;
    b.memoizedState = mj;
    return d;
  }
  f = a.child;
  a = f.sibling;
  d = Pg(f, { mode: "visible", children: d.children });
  (b.mode & 1) === 0 && (d.lanes = c);
  d.return = b;
  d.sibling = null;
  a !== null && (c = b.deletions, c === null ? (b.deletions = [a], b.flags |= 16) : c.push(a));
  b.child = d;
  b.memoizedState = null;
  return d;
}
function qj(a, b) {
  b = pj({ mode: "visible", children: b }, a.mode, 0, null);
  b.return = a;
  return a.child = b;
}
function sj(a, b, c, d) {
  d !== null && Jg(d);
  Ug(b, a.child, null, c);
  a = qj(b, b.pendingProps.children);
  a.flags |= 2;
  b.memoizedState = null;
  return a;
}
function rj(a, b, c, d, e, f, g) {
  if (c) {
    if (b.flags & 256)
      return b.flags &= -257, d = Ki(Error(p2(422))), sj(a, b, g, d);
    if (b.memoizedState !== null)
      return b.child = a.child, b.flags |= 128, null;
    f = d.fallback;
    e = b.mode;
    d = pj({ mode: "visible", children: d.children }, e, 0, null);
    f = Tg(f, e, g, null);
    f.flags |= 2;
    d.return = b;
    f.return = b;
    d.sibling = f;
    b.child = d;
    (b.mode & 1) !== 0 && Ug(b, a.child, null, g);
    b.child.memoizedState = nj(g);
    b.memoizedState = mj;
    return f;
  }
  if ((b.mode & 1) === 0)
    return sj(a, b, g, null);
  if (e.data === "$!") {
    d = e.nextSibling && e.nextSibling.dataset;
    if (d)
      var h = d.dgst;
    d = h;
    f = Error(p2(419));
    d = Ki(f, d, undefined);
    return sj(a, b, g, d);
  }
  h = (g & a.childLanes) !== 0;
  if (dh || h) {
    d = Q2;
    if (d !== null) {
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
        default:
          e = 0;
      }
      e = (e & (d.suspendedLanes | g)) !== 0 ? 0 : e;
      e !== 0 && e !== f.retryLane && (f.retryLane = e, ih(a, e), gi(d, a, e, -1));
    }
    tj();
    d = Ki(Error(p2(421)));
    return sj(a, b, g, d);
  }
  if (e.data === "$?")
    return b.flags |= 128, b.child = a.child, b = uj.bind(null, a), e._reactRetry = b, null;
  a = f.treeContext;
  yg = Lf(e.nextSibling);
  xg = b;
  I2 = true;
  zg = null;
  a !== null && (og[pg++] = rg, og[pg++] = sg, og[pg++] = qg, rg = a.id, sg = a.overflow, qg = b);
  b = qj(b, d.children);
  b.flags |= 4096;
  return b;
}
function vj(a, b, c) {
  a.lanes |= b;
  var d = a.alternate;
  d !== null && (d.lanes |= b);
  bh(a.return, b, c);
}
function wj(a, b, c, d, e) {
  var f = a.memoizedState;
  f === null ? a.memoizedState = { isBackwards: b, rendering: null, renderingStartTime: 0, last: d, tail: c, tailMode: e } : (f.isBackwards = b, f.rendering = null, f.renderingStartTime = 0, f.last = d, f.tail = c, f.tailMode = e);
}
function xj(a, b, c) {
  var d = b.pendingProps, e = d.revealOrder, f = d.tail;
  Xi(a, b, d.children, c);
  d = L2.current;
  if ((d & 2) !== 0)
    d = d & 1 | 2, b.flags |= 128;
  else {
    if (a !== null && (a.flags & 128) !== 0)
      a:
        for (a = b.child;a !== null; ) {
          if (a.tag === 13)
            a.memoizedState !== null && vj(a, c, b);
          else if (a.tag === 19)
            vj(a, c, b);
          else if (a.child !== null) {
            a.child.return = a;
            a = a.child;
            continue;
          }
          if (a === b)
            break a;
          for (;a.sibling === null; ) {
            if (a.return === null || a.return === b)
              break a;
            a = a.return;
          }
          a.sibling.return = a.return;
          a = a.sibling;
        }
    d &= 1;
  }
  G2(L2, d);
  if ((b.mode & 1) === 0)
    b.memoizedState = null;
  else
    switch (e) {
      case "forwards":
        c = b.child;
        for (e = null;c !== null; )
          a = c.alternate, a !== null && Ch(a) === null && (e = c), c = c.sibling;
        c = e;
        c === null ? (e = b.child, b.child = null) : (e = c.sibling, c.sibling = null);
        wj(b, false, e, c, f);
        break;
      case "backwards":
        c = null;
        e = b.child;
        for (b.child = null;e !== null; ) {
          a = e.alternate;
          if (a !== null && Ch(a) === null) {
            b.child = e;
            break;
          }
          a = e.sibling;
          e.sibling = c;
          c = e;
          e = a;
        }
        wj(b, true, c, null, f);
        break;
      case "together":
        wj(b, false, null, null, undefined);
        break;
      default:
        b.memoizedState = null;
    }
  return b.child;
}
function ij(a, b) {
  (b.mode & 1) === 0 && a !== null && (a.alternate = null, b.alternate = null, b.flags |= 2);
}
function Zi(a, b, c) {
  a !== null && (b.dependencies = a.dependencies);
  rh |= b.lanes;
  if ((c & b.childLanes) === 0)
    return null;
  if (a !== null && b.child !== a.child)
    throw Error(p2(153));
  if (b.child !== null) {
    a = b.child;
    c = Pg(a, a.pendingProps);
    b.child = c;
    for (c.return = b;a.sibling !== null; )
      a = a.sibling, c = c.sibling = Pg(a, a.pendingProps), c.return = b;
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
      G2(Wg, d._currentValue);
      d._currentValue = e;
      break;
    case 13:
      d = b.memoizedState;
      if (d !== null) {
        if (d.dehydrated !== null)
          return G2(L2, L2.current & 1), b.flags |= 128, null;
        if ((c & b.child.childLanes) !== 0)
          return oj(a, b, c);
        G2(L2, L2.current & 1);
        a = Zi(a, b, c);
        return a !== null ? a.sibling : null;
      }
      G2(L2, L2.current & 1);
      break;
    case 19:
      d = (c & b.childLanes) !== 0;
      if ((a.flags & 128) !== 0) {
        if (d)
          return xj(a, b, c);
        b.flags |= 128;
      }
      e = b.memoizedState;
      e !== null && (e.rendering = null, e.tail = null, e.lastEffect = null);
      G2(L2, L2.current);
      if (d)
        break;
      else
        return null;
    case 22:
    case 23:
      return b.lanes = 0, dj(a, b, c);
  }
  return Zi(a, b, c);
}
function Dj(a, b) {
  if (!I2)
    switch (a.tailMode) {
      case "hidden":
        b = a.tail;
        for (var c = null;b !== null; )
          b.alternate !== null && (c = b), b = b.sibling;
        c === null ? a.tail = null : c.sibling = null;
        break;
      case "collapsed":
        c = a.tail;
        for (var d = null;c !== null; )
          c.alternate !== null && (d = c), c = c.sibling;
        d === null ? b || a.tail === null ? a.tail = null : a.tail.sibling = null : d.sibling = null;
    }
}
function S2(a) {
  var b = a.alternate !== null && a.alternate.child === a.child, c = 0, d = 0;
  if (b)
    for (var e = a.child;e !== null; )
      c |= e.lanes | e.childLanes, d |= e.subtreeFlags & 14680064, d |= e.flags & 14680064, e.return = a, e = e.sibling;
  else
    for (e = a.child;e !== null; )
      c |= e.lanes | e.childLanes, d |= e.subtreeFlags, d |= e.flags, e.return = a, e = e.sibling;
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
    case 14:
      return S2(b), null;
    case 1:
      return Zf(b.type) && $f(), S2(b), null;
    case 3:
      d = b.stateNode;
      zh();
      E2(Wf);
      E2(H2);
      Eh();
      d.pendingContext && (d.context = d.pendingContext, d.pendingContext = null);
      if (a === null || a.child === null)
        Gg(b) ? b.flags |= 4 : a === null || a.memoizedState.isDehydrated && (b.flags & 256) === 0 || (b.flags |= 1024, zg !== null && (Fj(zg), zg = null));
      Aj(a, b);
      S2(b);
      return null;
    case 5:
      Bh(b);
      var e = xh(wh.current);
      c = b.type;
      if (a !== null && b.stateNode != null)
        Bj(a, b, c, d, e), a.ref !== b.ref && (b.flags |= 512, b.flags |= 2097152);
      else {
        if (!d) {
          if (b.stateNode === null)
            throw Error(p2(166));
          S2(b);
          return null;
        }
        a = xh(uh.current);
        if (Gg(b)) {
          d = b.stateNode;
          c = b.type;
          var f = b.memoizedProps;
          d[Of] = b;
          d[Pf] = f;
          a = (b.mode & 1) !== 0;
          switch (c) {
            case "dialog":
              D2("cancel", d);
              D2("close", d);
              break;
            case "iframe":
            case "object":
            case "embed":
              D2("load", d);
              break;
            case "video":
            case "audio":
              for (e = 0;e < lf.length; e++)
                D2(lf[e], d);
              break;
            case "source":
              D2("error", d);
              break;
            case "img":
            case "image":
            case "link":
              D2("error", d);
              D2("load", d);
              break;
            case "details":
              D2("toggle", d);
              break;
            case "input":
              Za(d, f);
              D2("invalid", d);
              break;
            case "select":
              d._wrapperState = { wasMultiple: !!f.multiple };
              D2("invalid", d);
              break;
            case "textarea":
              hb(d, f), D2("invalid", d);
          }
          ub(c, f);
          e = null;
          for (var g in f)
            if (f.hasOwnProperty(g)) {
              var h = f[g];
              g === "children" ? typeof h === "string" ? d.textContent !== h && (f.suppressHydrationWarning !== true && Af(d.textContent, h, a), e = ["children", h]) : typeof h === "number" && d.textContent !== "" + h && (f.suppressHydrationWarning !== true && Af(d.textContent, h, a), e = ["children", "" + h]) : ea.hasOwnProperty(g) && h != null && g === "onScroll" && D2("scroll", d);
            }
          switch (c) {
            case "input":
              Va(d);
              db(d, f, true);
              break;
            case "textarea":
              Va(d);
              jb(d);
              break;
            case "select":
            case "option":
              break;
            default:
              typeof f.onClick === "function" && (d.onclick = Bf);
          }
          d = e;
          b.updateQueue = d;
          d !== null && (b.flags |= 4);
        } else {
          g = e.nodeType === 9 ? e : e.ownerDocument;
          a === "http://www.w3.org/1999/xhtml" && (a = kb(c));
          a === "http://www.w3.org/1999/xhtml" ? c === "script" ? (a = g.createElement("div"), a.innerHTML = "<script><\/script>", a = a.removeChild(a.firstChild)) : typeof d.is === "string" ? a = g.createElement(c, { is: d.is }) : (a = g.createElement(c), c === "select" && (g = a, d.multiple ? g.multiple = true : d.size && (g.size = d.size))) : a = g.createElementNS(a, c);
          a[Of] = b;
          a[Pf] = d;
          zj(a, b, false, false);
          b.stateNode = a;
          a: {
            g = vb(c, d);
            switch (c) {
              case "dialog":
                D2("cancel", a);
                D2("close", a);
                e = d;
                break;
              case "iframe":
              case "object":
              case "embed":
                D2("load", a);
                e = d;
                break;
              case "video":
              case "audio":
                for (e = 0;e < lf.length; e++)
                  D2(lf[e], a);
                e = d;
                break;
              case "source":
                D2("error", a);
                e = d;
                break;
              case "img":
              case "image":
              case "link":
                D2("error", a);
                D2("load", a);
                e = d;
                break;
              case "details":
                D2("toggle", a);
                e = d;
                break;
              case "input":
                Za(a, d);
                e = Ya(a, d);
                D2("invalid", a);
                break;
              case "option":
                e = d;
                break;
              case "select":
                a._wrapperState = { wasMultiple: !!d.multiple };
                e = A2({}, d, { value: undefined });
                D2("invalid", a);
                break;
              case "textarea":
                hb(a, d);
                e = gb(a, d);
                D2("invalid", a);
                break;
              default:
                e = d;
            }
            ub(c, e);
            h = e;
            for (f in h)
              if (h.hasOwnProperty(f)) {
                var k = h[f];
                f === "style" ? sb(a, k) : f === "dangerouslySetInnerHTML" ? (k = k ? k.__html : undefined, k != null && nb(a, k)) : f === "children" ? typeof k === "string" ? (c !== "textarea" || k !== "") && ob(a, k) : typeof k === "number" && ob(a, "" + k) : f !== "suppressContentEditableWarning" && f !== "suppressHydrationWarning" && f !== "autoFocus" && (ea.hasOwnProperty(f) ? k != null && f === "onScroll" && D2("scroll", a) : k != null && ta(a, f, k, g));
              }
            switch (c) {
              case "input":
                Va(a);
                db(a, d, false);
                break;
              case "textarea":
                Va(a);
                jb(a);
                break;
              case "option":
                d.value != null && a.setAttribute("value", "" + Sa(d.value));
                break;
              case "select":
                a.multiple = !!d.multiple;
                f = d.value;
                f != null ? fb(a, !!d.multiple, f, false) : d.defaultValue != null && fb(a, !!d.multiple, d.defaultValue, true);
                break;
              default:
                typeof e.onClick === "function" && (a.onclick = Bf);
            }
            switch (c) {
              case "button":
              case "input":
              case "select":
              case "textarea":
                d = !!d.autoFocus;
                break a;
              case "img":
                d = true;
                break a;
              default:
                d = false;
            }
          }
          d && (b.flags |= 4);
        }
        b.ref !== null && (b.flags |= 512, b.flags |= 2097152);
      }
      S2(b);
      return null;
    case 6:
      if (a && b.stateNode != null)
        Cj(a, b, a.memoizedProps, d);
      else {
        if (typeof d !== "string" && b.stateNode === null)
          throw Error(p2(166));
        c = xh(wh.current);
        xh(uh.current);
        if (Gg(b)) {
          d = b.stateNode;
          c = b.memoizedProps;
          d[Of] = b;
          if (f = d.nodeValue !== c) {
            if (a = xg, a !== null)
              switch (a.tag) {
                case 3:
                  Af(d.nodeValue, c, (a.mode & 1) !== 0);
                  break;
                case 5:
                  a.memoizedProps.suppressHydrationWarning !== true && Af(d.nodeValue, c, (a.mode & 1) !== 0);
              }
          }
          f && (b.flags |= 4);
        } else
          d = (c.nodeType === 9 ? c : c.ownerDocument).createTextNode(d), d[Of] = b, b.stateNode = d;
      }
      S2(b);
      return null;
    case 13:
      E2(L2);
      d = b.memoizedState;
      if (a === null || a.memoizedState !== null && a.memoizedState.dehydrated !== null) {
        if (I2 && yg !== null && (b.mode & 1) !== 0 && (b.flags & 128) === 0)
          Hg(), Ig(), b.flags |= 98560, f = false;
        else if (f = Gg(b), d !== null && d.dehydrated !== null) {
          if (a === null) {
            if (!f)
              throw Error(p2(318));
            f = b.memoizedState;
            f = f !== null ? f.dehydrated : null;
            if (!f)
              throw Error(p2(317));
            f[Of] = b;
          } else
            Ig(), (b.flags & 128) === 0 && (b.memoizedState = null), b.flags |= 4;
          S2(b);
          f = false;
        } else
          zg !== null && (Fj(zg), zg = null), f = true;
        if (!f)
          return b.flags & 65536 ? b : null;
      }
      if ((b.flags & 128) !== 0)
        return b.lanes = c, b;
      d = d !== null;
      d !== (a !== null && a.memoizedState !== null) && d && (b.child.flags |= 8192, (b.mode & 1) !== 0 && (a === null || (L2.current & 1) !== 0 ? T2 === 0 && (T2 = 3) : tj()));
      b.updateQueue !== null && (b.flags |= 4);
      S2(b);
      return null;
    case 4:
      return zh(), Aj(a, b), a === null && sf(b.stateNode.containerInfo), S2(b), null;
    case 10:
      return ah(b.type._context), S2(b), null;
    case 17:
      return Zf(b.type) && $f(), S2(b), null;
    case 19:
      E2(L2);
      f = b.memoizedState;
      if (f === null)
        return S2(b), null;
      d = (b.flags & 128) !== 0;
      g = f.rendering;
      if (g === null)
        if (d)
          Dj(f, false);
        else {
          if (T2 !== 0 || a !== null && (a.flags & 128) !== 0)
            for (a = b.child;a !== null; ) {
              g = Ch(a);
              if (g !== null) {
                b.flags |= 128;
                Dj(f, false);
                d = g.updateQueue;
                d !== null && (b.updateQueue = d, b.flags |= 4);
                b.subtreeFlags = 0;
                d = c;
                for (c = b.child;c !== null; )
                  f = c, a = d, f.flags &= 14680066, g = f.alternate, g === null ? (f.childLanes = 0, f.lanes = a, f.child = null, f.subtreeFlags = 0, f.memoizedProps = null, f.memoizedState = null, f.updateQueue = null, f.dependencies = null, f.stateNode = null) : (f.childLanes = g.childLanes, f.lanes = g.lanes, f.child = g.child, f.subtreeFlags = 0, f.deletions = null, f.memoizedProps = g.memoizedProps, f.memoizedState = g.memoizedState, f.updateQueue = g.updateQueue, f.type = g.type, a = g.dependencies, f.dependencies = a === null ? null : { lanes: a.lanes, firstContext: a.firstContext }), c = c.sibling;
                G2(L2, L2.current & 1 | 2);
                return b.child;
              }
              a = a.sibling;
            }
          f.tail !== null && B2() > Gj && (b.flags |= 128, d = true, Dj(f, false), b.lanes = 4194304);
        }
      else {
        if (!d)
          if (a = Ch(g), a !== null) {
            if (b.flags |= 128, d = true, c = a.updateQueue, c !== null && (b.updateQueue = c, b.flags |= 4), Dj(f, true), f.tail === null && f.tailMode === "hidden" && !g.alternate && !I2)
              return S2(b), null;
          } else
            2 * B2() - f.renderingStartTime > Gj && c !== 1073741824 && (b.flags |= 128, d = true, Dj(f, false), b.lanes = 4194304);
        f.isBackwards ? (g.sibling = b.child, b.child = g) : (c = f.last, c !== null ? c.sibling = g : b.child = g, f.last = g);
      }
      if (f.tail !== null)
        return b = f.tail, f.rendering = b, f.tail = b.sibling, f.renderingStartTime = B2(), b.sibling = null, c = L2.current, G2(L2, d ? c & 1 | 2 : c & 1), b;
      S2(b);
      return null;
    case 22:
    case 23:
      return Hj(), d = b.memoizedState !== null, a !== null && a.memoizedState !== null !== d && (b.flags |= 8192), d && (b.mode & 1) !== 0 ? (fj & 1073741824) !== 0 && (S2(b), b.subtreeFlags & 6 && (b.flags |= 8192)) : S2(b), null;
    case 24:
      return null;
    case 25:
      return null;
  }
  throw Error(p2(156, b.tag));
}
function Ij(a, b) {
  wg(b);
  switch (b.tag) {
    case 1:
      return Zf(b.type) && $f(), a = b.flags, a & 65536 ? (b.flags = a & -65537 | 128, b) : null;
    case 3:
      return zh(), E2(Wf), E2(H2), Eh(), a = b.flags, (a & 65536) !== 0 && (a & 128) === 0 ? (b.flags = a & -65537 | 128, b) : null;
    case 5:
      return Bh(b), null;
    case 13:
      E2(L2);
      a = b.memoizedState;
      if (a !== null && a.dehydrated !== null) {
        if (b.alternate === null)
          throw Error(p2(340));
        Ig();
      }
      a = b.flags;
      return a & 65536 ? (b.flags = a & -65537 | 128, b) : null;
    case 19:
      return E2(L2), null;
    case 4:
      return zh(), null;
    case 10:
      return ah(b.type._context), null;
    case 22:
    case 23:
      return Hj(), null;
    case 24:
      return null;
    default:
      return null;
  }
}
function Lj(a, b) {
  var c = a.ref;
  if (c !== null)
    if (typeof c === "function")
      try {
        c(null);
      } catch (d) {
        W2(a, b, d);
      }
    else
      c.current = null;
}
function Mj(a, b, c) {
  try {
    c();
  } catch (d) {
    W2(a, b, d);
  }
}
function Oj(a, b) {
  Cf = dd;
  a = Me();
  if (Ne(a)) {
    if ("selectionStart" in a)
      var c = { start: a.selectionStart, end: a.selectionEnd };
    else
      a: {
        c = (c = a.ownerDocument) && c.defaultView || window;
        var d = c.getSelection && c.getSelection();
        if (d && d.rangeCount !== 0) {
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
          b:
            for (;; ) {
              for (var y;; ) {
                q !== c || e !== 0 && q.nodeType !== 3 || (h = g + e);
                q !== f || d !== 0 && q.nodeType !== 3 || (k = g + d);
                q.nodeType === 3 && (g += q.nodeValue.length);
                if ((y = q.firstChild) === null)
                  break;
                r = q;
                q = y;
              }
              for (;; ) {
                if (q === a)
                  break b;
                r === c && ++l === e && (h = g);
                r === f && ++m === d && (k = g);
                if ((y = q.nextSibling) !== null)
                  break;
                q = r;
                r = q.parentNode;
              }
              q = y;
            }
          c = h === -1 || k === -1 ? null : { start: h, end: k };
        } else
          c = null;
      }
    c = c || { start: 0, end: 0 };
  } else
    c = null;
  Df = { focusedElem: a, selectionRange: c };
  dd = false;
  for (V2 = b;V2 !== null; )
    if (b = V2, a = b.child, (b.subtreeFlags & 1028) !== 0 && a !== null)
      a.return = b, V2 = a;
    else
      for (;V2 !== null; ) {
        b = V2;
        try {
          var n = b.alternate;
          if ((b.flags & 1024) !== 0)
            switch (b.tag) {
              case 0:
              case 11:
              case 15:
                break;
              case 1:
                if (n !== null) {
                  var t = n.memoizedProps, J = n.memoizedState, x = b.stateNode, w = x.getSnapshotBeforeUpdate(b.elementType === b.type ? t : Ci(b.type, t), J);
                  x.__reactInternalSnapshotBeforeUpdate = w;
                }
                break;
              case 3:
                var u = b.stateNode.containerInfo;
                u.nodeType === 1 ? u.textContent = "" : u.nodeType === 9 && u.documentElement && u.removeChild(u.documentElement);
                break;
              case 5:
              case 6:
              case 4:
              case 17:
                break;
              default:
                throw Error(p2(163));
            }
        } catch (F) {
          W2(b, b.return, F);
        }
        a = b.sibling;
        if (a !== null) {
          a.return = b.return;
          V2 = a;
          break;
        }
        V2 = b.return;
      }
  n = Nj;
  Nj = false;
  return n;
}
function Pj(a, b, c) {
  var d = b.updateQueue;
  d = d !== null ? d.lastEffect : null;
  if (d !== null) {
    var e = d = d.next;
    do {
      if ((e.tag & a) === a) {
        var f = e.destroy;
        e.destroy = undefined;
        f !== undefined && Mj(b, c, f);
      }
      e = e.next;
    } while (e !== d);
  }
}
function Qj(a, b) {
  b = b.updateQueue;
  b = b !== null ? b.lastEffect : null;
  if (b !== null) {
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
  if (b !== null) {
    var c = a.stateNode;
    switch (a.tag) {
      case 5:
        a = c;
        break;
      default:
        a = c;
    }
    typeof b === "function" ? b(a) : b.current = a;
  }
}
function Sj(a) {
  var b = a.alternate;
  b !== null && (a.alternate = null, Sj(b));
  a.child = null;
  a.deletions = null;
  a.sibling = null;
  a.tag === 5 && (b = a.stateNode, b !== null && (delete b[Of], delete b[Pf], delete b[of], delete b[Qf], delete b[Rf]));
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
  return a.tag === 5 || a.tag === 3 || a.tag === 4;
}
function Uj(a) {
  a:
    for (;; ) {
      for (;a.sibling === null; ) {
        if (a.return === null || Tj(a.return))
          return null;
        a = a.return;
      }
      a.sibling.return = a.return;
      for (a = a.sibling;a.tag !== 5 && a.tag !== 6 && a.tag !== 18; ) {
        if (a.flags & 2)
          continue a;
        if (a.child === null || a.tag === 4)
          continue a;
        else
          a.child.return = a, a = a.child;
      }
      if (!(a.flags & 2))
        return a.stateNode;
    }
}
function Vj(a, b, c) {
  var d = a.tag;
  if (d === 5 || d === 6)
    a = a.stateNode, b ? c.nodeType === 8 ? c.parentNode.insertBefore(a, b) : c.insertBefore(a, b) : (c.nodeType === 8 ? (b = c.parentNode, b.insertBefore(a, c)) : (b = c, b.appendChild(a)), c = c._reactRootContainer, c !== null && c !== undefined || b.onclick !== null || (b.onclick = Bf));
  else if (d !== 4 && (a = a.child, a !== null))
    for (Vj(a, b, c), a = a.sibling;a !== null; )
      Vj(a, b, c), a = a.sibling;
}
function Wj(a, b, c) {
  var d = a.tag;
  if (d === 5 || d === 6)
    a = a.stateNode, b ? c.insertBefore(a, b) : c.appendChild(a);
  else if (d !== 4 && (a = a.child, a !== null))
    for (Wj(a, b, c), a = a.sibling;a !== null; )
      Wj(a, b, c), a = a.sibling;
}
function Yj(a, b, c) {
  for (c = c.child;c !== null; )
    Zj(a, b, c), c = c.sibling;
}
function Zj(a, b, c) {
  if (lc && typeof lc.onCommitFiberUnmount === "function")
    try {
      lc.onCommitFiberUnmount(kc, c);
    } catch (h) {}
  switch (c.tag) {
    case 5:
      U2 || Lj(c, b);
    case 6:
      var d = X2, e = Xj;
      X2 = null;
      Yj(a, b, c);
      X2 = d;
      Xj = e;
      X2 !== null && (Xj ? (a = X2, c = c.stateNode, a.nodeType === 8 ? a.parentNode.removeChild(c) : a.removeChild(c)) : X2.removeChild(c.stateNode));
      break;
    case 18:
      X2 !== null && (Xj ? (a = X2, c = c.stateNode, a.nodeType === 8 ? Kf(a.parentNode, c) : a.nodeType === 1 && Kf(a, c), bd(a)) : Kf(X2, c.stateNode));
      break;
    case 4:
      d = X2;
      e = Xj;
      X2 = c.stateNode.containerInfo;
      Xj = true;
      Yj(a, b, c);
      X2 = d;
      Xj = e;
      break;
    case 0:
    case 11:
    case 14:
    case 15:
      if (!U2 && (d = c.updateQueue, d !== null && (d = d.lastEffect, d !== null))) {
        e = d = d.next;
        do {
          var f = e, g = f.destroy;
          f = f.tag;
          g !== undefined && ((f & 2) !== 0 ? Mj(c, b, g) : (f & 4) !== 0 && Mj(c, b, g));
          e = e.next;
        } while (e !== d);
      }
      Yj(a, b, c);
      break;
    case 1:
      if (!U2 && (Lj(c, b), d = c.stateNode, typeof d.componentWillUnmount === "function"))
        try {
          d.props = c.memoizedProps, d.state = c.memoizedState, d.componentWillUnmount();
        } catch (h) {
          W2(c, b, h);
        }
      Yj(a, b, c);
      break;
    case 21:
      Yj(a, b, c);
      break;
    case 22:
      c.mode & 1 ? (U2 = (d = U2) || c.memoizedState !== null, Yj(a, b, c), U2 = d) : Yj(a, b, c);
      break;
    default:
      Yj(a, b, c);
  }
}
function ak(a) {
  var b = a.updateQueue;
  if (b !== null) {
    a.updateQueue = null;
    var c = a.stateNode;
    c === null && (c = a.stateNode = new Kj);
    b.forEach(function(b) {
      var d = bk.bind(null, a, b);
      c.has(b) || (c.add(b), b.then(d, d));
    });
  }
}
function ck(a, b) {
  var c = b.deletions;
  if (c !== null)
    for (var d = 0;d < c.length; d++) {
      var e = c[d];
      try {
        var f = a, g = b, h = g;
        a:
          for (;h !== null; ) {
            switch (h.tag) {
              case 5:
                X2 = h.stateNode;
                Xj = false;
                break a;
              case 3:
                X2 = h.stateNode.containerInfo;
                Xj = true;
                break a;
              case 4:
                X2 = h.stateNode.containerInfo;
                Xj = true;
                break a;
            }
            h = h.return;
          }
        if (X2 === null)
          throw Error(p2(160));
        Zj(f, g, e);
        X2 = null;
        Xj = false;
        var k = e.alternate;
        k !== null && (k.return = null);
        e.return = null;
      } catch (l) {
        W2(e, b, l);
      }
    }
  if (b.subtreeFlags & 12854)
    for (b = b.child;b !== null; )
      dk(b, a), b = b.sibling;
}
function dk(a, b) {
  var { alternate: c, flags: d } = a;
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
          W2(a, a.return, t);
        }
        try {
          Pj(5, a, a.return);
        } catch (t) {
          W2(a, a.return, t);
        }
      }
      break;
    case 1:
      ck(b, a);
      ek(a);
      d & 512 && c !== null && Lj(c, c.return);
      break;
    case 5:
      ck(b, a);
      ek(a);
      d & 512 && c !== null && Lj(c, c.return);
      if (a.flags & 32) {
        var e = a.stateNode;
        try {
          ob(e, "");
        } catch (t) {
          W2(a, a.return, t);
        }
      }
      if (d & 4 && (e = a.stateNode, e != null)) {
        var f = a.memoizedProps, g = c !== null ? c.memoizedProps : f, { type: h, updateQueue: k } = a;
        a.updateQueue = null;
        if (k !== null)
          try {
            h === "input" && f.type === "radio" && f.name != null && ab(e, f);
            vb(h, g);
            var l = vb(h, f);
            for (g = 0;g < k.length; g += 2) {
              var m = k[g], q = k[g + 1];
              m === "style" ? sb(e, q) : m === "dangerouslySetInnerHTML" ? nb(e, q) : m === "children" ? ob(e, q) : ta(e, m, q, l);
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
                y != null ? fb(e, !!f.multiple, y, false) : r !== !!f.multiple && (f.defaultValue != null ? fb(e, !!f.multiple, f.defaultValue, true) : fb(e, !!f.multiple, f.multiple ? [] : "", false));
            }
            e[Pf] = f;
          } catch (t) {
            W2(a, a.return, t);
          }
      }
      break;
    case 6:
      ck(b, a);
      ek(a);
      if (d & 4) {
        if (a.stateNode === null)
          throw Error(p2(162));
        e = a.stateNode;
        f = a.memoizedProps;
        try {
          e.nodeValue = f;
        } catch (t) {
          W2(a, a.return, t);
        }
      }
      break;
    case 3:
      ck(b, a);
      ek(a);
      if (d & 4 && c !== null && c.memoizedState.isDehydrated)
        try {
          bd(b.containerInfo);
        } catch (t) {
          W2(a, a.return, t);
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
      e.flags & 8192 && (f = e.memoizedState !== null, e.stateNode.isHidden = f, !f || e.alternate !== null && e.alternate.memoizedState !== null || (fk = B2()));
      d & 4 && ak(a);
      break;
    case 22:
      m = c !== null && c.memoizedState !== null;
      a.mode & 1 ? (U2 = (l = U2) || m, ck(b, a), U2 = l) : ck(b, a);
      ek(a);
      if (d & 8192) {
        l = a.memoizedState !== null;
        if ((a.stateNode.isHidden = l) && !m && (a.mode & 1) !== 0)
          for (V2 = a, m = a.child;m !== null; ) {
            for (q = V2 = m;V2 !== null; ) {
              r = V2;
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
                  if (typeof n.componentWillUnmount === "function") {
                    d = r;
                    c = r.return;
                    try {
                      b = d, n.props = b.memoizedProps, n.state = b.memoizedState, n.componentWillUnmount();
                    } catch (t) {
                      W2(d, c, t);
                    }
                  }
                  break;
                case 5:
                  Lj(r, r.return);
                  break;
                case 22:
                  if (r.memoizedState !== null) {
                    gk(q);
                    continue;
                  }
              }
              y !== null ? (y.return = r, V2 = y) : gk(q);
            }
            m = m.sibling;
          }
        a:
          for (m = null, q = a;; ) {
            if (q.tag === 5) {
              if (m === null) {
                m = q;
                try {
                  e = q.stateNode, l ? (f = e.style, typeof f.setProperty === "function" ? f.setProperty("display", "none", "important") : f.display = "none") : (h = q.stateNode, k = q.memoizedProps.style, g = k !== undefined && k !== null && k.hasOwnProperty("display") ? k.display : null, h.style.display = rb("display", g));
                } catch (t) {
                  W2(a, a.return, t);
                }
              }
            } else if (q.tag === 6) {
              if (m === null)
                try {
                  q.stateNode.nodeValue = l ? "" : q.memoizedProps;
                } catch (t) {
                  W2(a, a.return, t);
                }
            } else if ((q.tag !== 22 && q.tag !== 23 || q.memoizedState === null || q === a) && q.child !== null) {
              q.child.return = q;
              q = q.child;
              continue;
            }
            if (q === a)
              break a;
            for (;q.sibling === null; ) {
              if (q.return === null || q.return === a)
                break a;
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
    case 21:
      break;
    default:
      ck(b, a), ek(a);
  }
}
function ek(a) {
  var b = a.flags;
  if (b & 2) {
    try {
      a: {
        for (var c = a.return;c !== null; ) {
          if (Tj(c)) {
            var d = c;
            break a;
          }
          c = c.return;
        }
        throw Error(p2(160));
      }
      switch (d.tag) {
        case 5:
          var e = d.stateNode;
          d.flags & 32 && (ob(e, ""), d.flags &= -33);
          var f = Uj(a);
          Wj(a, f, e);
          break;
        case 3:
        case 4:
          var g = d.stateNode.containerInfo, h = Uj(a);
          Vj(a, h, g);
          break;
        default:
          throw Error(p2(161));
      }
    } catch (k) {
      W2(a, a.return, k);
    }
    a.flags &= -3;
  }
  b & 4096 && (a.flags &= -4097);
}
function hk(a, b, c) {
  V2 = a;
  ik(a, b, c);
}
function ik(a, b, c) {
  for (var d = (a.mode & 1) !== 0;V2 !== null; ) {
    var e = V2, f = e.child;
    if (e.tag === 22 && d) {
      var g = e.memoizedState !== null || Jj;
      if (!g) {
        var h = e.alternate, k = h !== null && h.memoizedState !== null || U2;
        h = Jj;
        var l = U2;
        Jj = g;
        if ((U2 = k) && !l)
          for (V2 = e;V2 !== null; )
            g = V2, k = g.child, g.tag === 22 && g.memoizedState !== null ? jk(e) : k !== null ? (k.return = g, V2 = k) : jk(e);
        for (;f !== null; )
          V2 = f, ik(f, b, c), f = f.sibling;
        V2 = e;
        Jj = h;
        U2 = l;
      }
      kk(a, b, c);
    } else
      (e.subtreeFlags & 8772) !== 0 && f !== null ? (f.return = e, V2 = f) : kk(a, b, c);
  }
}
function kk(a) {
  for (;V2 !== null; ) {
    var b = V2;
    if ((b.flags & 8772) !== 0) {
      var c = b.alternate;
      try {
        if ((b.flags & 8772) !== 0)
          switch (b.tag) {
            case 0:
            case 11:
            case 15:
              U2 || Qj(5, b);
              break;
            case 1:
              var d = b.stateNode;
              if (b.flags & 4 && !U2)
                if (c === null)
                  d.componentDidMount();
                else {
                  var e = b.elementType === b.type ? c.memoizedProps : Ci(b.type, c.memoizedProps);
                  d.componentDidUpdate(e, c.memoizedState, d.__reactInternalSnapshotBeforeUpdate);
                }
              var f = b.updateQueue;
              f !== null && sh(b, f, d);
              break;
            case 3:
              var g = b.updateQueue;
              if (g !== null) {
                c = null;
                if (b.child !== null)
                  switch (b.child.tag) {
                    case 5:
                      c = b.child.stateNode;
                      break;
                    case 1:
                      c = b.child.stateNode;
                  }
                sh(b, g, c);
              }
              break;
            case 5:
              var h = b.stateNode;
              if (c === null && b.flags & 4) {
                c = h;
                var k = b.memoizedProps;
                switch (b.type) {
                  case "button":
                  case "input":
                  case "select":
                  case "textarea":
                    k.autoFocus && c.focus();
                    break;
                  case "img":
                    k.src && (c.src = k.src);
                }
              }
              break;
            case 6:
              break;
            case 4:
              break;
            case 12:
              break;
            case 13:
              if (b.memoizedState === null) {
                var l = b.alternate;
                if (l !== null) {
                  var m = l.memoizedState;
                  if (m !== null) {
                    var q = m.dehydrated;
                    q !== null && bd(q);
                  }
                }
              }
              break;
            case 19:
            case 17:
            case 21:
            case 22:
            case 23:
            case 25:
              break;
            default:
              throw Error(p2(163));
          }
        U2 || b.flags & 512 && Rj(b);
      } catch (r) {
        W2(b, b.return, r);
      }
    }
    if (b === a) {
      V2 = null;
      break;
    }
    c = b.sibling;
    if (c !== null) {
      c.return = b.return;
      V2 = c;
      break;
    }
    V2 = b.return;
  }
}
function gk(a) {
  for (;V2 !== null; ) {
    var b = V2;
    if (b === a) {
      V2 = null;
      break;
    }
    var c = b.sibling;
    if (c !== null) {
      c.return = b.return;
      V2 = c;
      break;
    }
    V2 = b.return;
  }
}
function jk(a) {
  for (;V2 !== null; ) {
    var b = V2;
    try {
      switch (b.tag) {
        case 0:
        case 11:
        case 15:
          var c = b.return;
          try {
            Qj(4, b);
          } catch (k) {
            W2(b, c, k);
          }
          break;
        case 1:
          var d = b.stateNode;
          if (typeof d.componentDidMount === "function") {
            var e = b.return;
            try {
              d.componentDidMount();
            } catch (k) {
              W2(b, e, k);
            }
          }
          var f = b.return;
          try {
            Rj(b);
          } catch (k) {
            W2(b, f, k);
          }
          break;
        case 5:
          var g = b.return;
          try {
            Rj(b);
          } catch (k) {
            W2(b, g, k);
          }
      }
    } catch (k) {
      W2(b, b.return, k);
    }
    if (b === a) {
      V2 = null;
      break;
    }
    var h = b.sibling;
    if (h !== null) {
      h.return = b.return;
      V2 = h;
      break;
    }
    V2 = b.return;
  }
}
function R2() {
  return (K2 & 6) !== 0 ? B2() : Ak !== -1 ? Ak : Ak = B2();
}
function yi(a) {
  if ((a.mode & 1) === 0)
    return 1;
  if ((K2 & 2) !== 0 && Z !== 0)
    return Z & -Z;
  if (Kg.transition !== null)
    return Bk === 0 && (Bk = yc()), Bk;
  a = C2;
  if (a !== 0)
    return a;
  a = window.event;
  a = a === undefined ? 16 : jd(a.type);
  return a;
}
function gi(a, b, c, d) {
  if (50 < yk)
    throw yk = 0, zk = null, Error(p2(185));
  Ac(a, c, d);
  if ((K2 & 2) === 0 || a !== Q2)
    a === Q2 && ((K2 & 2) === 0 && (qk |= c), T2 === 4 && Ck(a, Z)), Dk(a, d), c === 1 && K2 === 0 && (b.mode & 1) === 0 && (Gj = B2() + 500, fg && jg());
}
function Dk(a, b) {
  var c = a.callbackNode;
  wc(a, b);
  var d = uc(a, a === Q2 ? Z : 0);
  if (d === 0)
    c !== null && bc(c), a.callbackNode = null, a.callbackPriority = 0;
  else if (b = d & -d, a.callbackPriority !== b) {
    c != null && bc(c);
    if (b === 1)
      a.tag === 0 ? ig(Ek.bind(null, a)) : hg(Ek.bind(null, a)), Jf(function() {
        (K2 & 6) === 0 && jg();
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
        default:
          c = hc;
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
  if ((K2 & 6) !== 0)
    throw Error(p2(327));
  var c = a.callbackNode;
  if (Hk() && a.callbackNode !== c)
    return null;
  var d = uc(a, a === Q2 ? Z : 0);
  if (d === 0)
    return null;
  if ((d & 30) !== 0 || (d & a.expiredLanes) !== 0 || b)
    b = Ik(a, d);
  else {
    b = d;
    var e = K2;
    K2 |= 2;
    var f = Jk();
    if (Q2 !== a || Z !== b)
      uk = null, Gj = B2() + 500, Kk(a, b);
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
    K2 = e;
    Y !== null ? b = 0 : (Q2 = null, Z = 0, b = T2);
  }
  if (b !== 0) {
    b === 2 && (e = xc(a), e !== 0 && (d = e, b = Nk(a, e)));
    if (b === 1)
      throw c = pk, Kk(a, 0), Ck(a, d), Dk(a, B2()), c;
    if (b === 6)
      Ck(a, d);
    else {
      e = a.current.alternate;
      if ((d & 30) === 0 && !Ok(e) && (b = Ik(a, d), b === 2 && (f = xc(a), f !== 0 && (d = f, b = Nk(a, f))), b === 1))
        throw c = pk, Kk(a, 0), Ck(a, d), Dk(a, B2()), c;
      a.finishedWork = e;
      a.finishedLanes = d;
      switch (b) {
        case 0:
        case 1:
          throw Error(p2(345));
        case 2:
          Pk(a, tk, uk);
          break;
        case 3:
          Ck(a, d);
          if ((d & 130023424) === d && (b = fk + 500 - B2(), 10 < b)) {
            if (uc(a, 0) !== 0)
              break;
            e = a.suspendedLanes;
            if ((e & d) !== d) {
              R2();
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
          if ((d & 4194240) === d)
            break;
          b = a.eventTimes;
          for (e = -1;0 < d; ) {
            var g = 31 - oc(d);
            f = 1 << g;
            g = b[g];
            g > e && (e = g);
            d &= ~f;
          }
          d = e;
          d = B2() - d;
          d = (120 > d ? 120 : 480 > d ? 480 : 1080 > d ? 1080 : 1920 > d ? 1920 : 3000 > d ? 3000 : 4320 > d ? 4320 : 1960 * lk(d / 1960)) - d;
          if (10 < d) {
            a.timeoutHandle = Ff(Pk.bind(null, a, tk, uk), d);
            break;
          }
          Pk(a, tk, uk);
          break;
        case 5:
          Pk(a, tk, uk);
          break;
        default:
          throw Error(p2(329));
      }
    }
  }
  Dk(a, B2());
  return a.callbackNode === c ? Gk.bind(null, a) : null;
}
function Nk(a, b) {
  var c = sk;
  a.current.memoizedState.isDehydrated && (Kk(a, b).flags |= 256);
  a = Ik(a, b);
  a !== 2 && (b = tk, tk = c, b !== null && Fj(b));
  return a;
}
function Fj(a) {
  tk === null ? tk = a : tk.push.apply(tk, a);
}
function Ok(a) {
  for (var b = a;; ) {
    if (b.flags & 16384) {
      var c = b.updateQueue;
      if (c !== null && (c = c.stores, c !== null))
        for (var d = 0;d < c.length; d++) {
          var e = c[d], f = e.getSnapshot;
          e = e.value;
          try {
            if (!He(f(), e))
              return false;
          } catch (g) {
            return false;
          }
        }
    }
    c = b.child;
    if (b.subtreeFlags & 16384 && c !== null)
      c.return = b, b = c;
    else {
      if (b === a)
        break;
      for (;b.sibling === null; ) {
        if (b.return === null || b.return === a)
          return true;
        b = b.return;
      }
      b.sibling.return = b.return;
      b = b.sibling;
    }
  }
  return true;
}
function Ck(a, b) {
  b &= ~rk;
  b &= ~qk;
  a.suspendedLanes |= b;
  a.pingedLanes &= ~b;
  for (a = a.expirationTimes;0 < b; ) {
    var c = 31 - oc(b), d = 1 << c;
    a[c] = -1;
    b &= ~d;
  }
}
function Ek(a) {
  if ((K2 & 6) !== 0)
    throw Error(p2(327));
  Hk();
  var b = uc(a, 0);
  if ((b & 1) === 0)
    return Dk(a, B2()), null;
  var c = Ik(a, b);
  if (a.tag !== 0 && c === 2) {
    var d = xc(a);
    d !== 0 && (b = d, c = Nk(a, d));
  }
  if (c === 1)
    throw c = pk, Kk(a, 0), Ck(a, b), Dk(a, B2()), c;
  if (c === 6)
    throw Error(p2(345));
  a.finishedWork = a.current.alternate;
  a.finishedLanes = b;
  Pk(a, tk, uk);
  Dk(a, B2());
  return null;
}
function Qk(a, b) {
  var c = K2;
  K2 |= 1;
  try {
    return a(b);
  } finally {
    K2 = c, K2 === 0 && (Gj = B2() + 500, fg && jg());
  }
}
function Rk(a) {
  wk !== null && wk.tag === 0 && (K2 & 6) === 0 && Hk();
  var b = K2;
  K2 |= 1;
  var c = ok.transition, d = C2;
  try {
    if (ok.transition = null, C2 = 1, a)
      return a();
  } finally {
    C2 = d, ok.transition = c, K2 = b, (K2 & 6) === 0 && jg();
  }
}
function Hj() {
  fj = ej.current;
  E2(ej);
}
function Kk(a, b) {
  a.finishedWork = null;
  a.finishedLanes = 0;
  var c = a.timeoutHandle;
  c !== -1 && (a.timeoutHandle = -1, Gf(c));
  if (Y !== null)
    for (c = Y.return;c !== null; ) {
      var d = c;
      wg(d);
      switch (d.tag) {
        case 1:
          d = d.type.childContextTypes;
          d !== null && d !== undefined && $f();
          break;
        case 3:
          zh();
          E2(Wf);
          E2(H2);
          Eh();
          break;
        case 5:
          Bh(d);
          break;
        case 4:
          zh();
          break;
        case 13:
          E2(L2);
          break;
        case 19:
          E2(L2);
          break;
        case 10:
          ah(d.type._context);
          break;
        case 22:
        case 23:
          Hj();
      }
      c = c.return;
    }
  Q2 = a;
  Y = a = Pg(a.current, null);
  Z = fj = b;
  T2 = 0;
  pk = null;
  rk = qk = rh = 0;
  tk = sk = null;
  if (fh !== null) {
    for (b = 0;b < fh.length; b++)
      if (c = fh[b], d = c.interleaved, d !== null) {
        c.interleaved = null;
        var e = d.next, f = c.pending;
        if (f !== null) {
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
        for (var d = M2.memoizedState;d !== null; ) {
          var e = d.queue;
          e !== null && (e.pending = null);
          d = d.next;
        }
        Ih = false;
      }
      Hh = 0;
      O2 = N2 = M2 = null;
      Jh = false;
      Kh = 0;
      nk.current = null;
      if (c === null || c.return === null) {
        T2 = 1;
        pk = b;
        Y = null;
        break;
      }
      a: {
        var f = a, g = c.return, h = c, k = b;
        b = Z;
        h.flags |= 32768;
        if (k !== null && typeof k === "object" && typeof k.then === "function") {
          var l = k, m = h, q = m.tag;
          if ((m.mode & 1) === 0 && (q === 0 || q === 11 || q === 15)) {
            var r = m.alternate;
            r ? (m.updateQueue = r.updateQueue, m.memoizedState = r.memoizedState, m.lanes = r.lanes) : (m.updateQueue = null, m.memoizedState = null);
          }
          var y = Ui(g);
          if (y !== null) {
            y.flags &= -257;
            Vi(y, g, h, f, b);
            y.mode & 1 && Si(f, l, b);
            b = y;
            k = l;
            var n = b.updateQueue;
            if (n === null) {
              var t = new Set;
              t.add(k);
              b.updateQueue = t;
            } else
              n.add(k);
            break a;
          } else {
            if ((b & 1) === 0) {
              Si(f, l, b);
              tj();
              break a;
            }
            k = Error(p2(426));
          }
        } else if (I2 && h.mode & 1) {
          var J = Ui(g);
          if (J !== null) {
            (J.flags & 65536) === 0 && (J.flags |= 256);
            Vi(J, g, h, f, b);
            Jg(Ji(k, h));
            break a;
          }
        }
        f = k = Ji(k, h);
        T2 !== 4 && (T2 = 2);
        sk === null ? sk = [f] : sk.push(f);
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
              if ((f.flags & 128) === 0 && (typeof w.getDerivedStateFromError === "function" || u !== null && typeof u.componentDidCatch === "function" && (Ri === null || !Ri.has(u)))) {
                f.flags |= 65536;
                b &= -b;
                f.lanes |= b;
                var F = Qi(f, h, b);
                ph(f, F);
                break a;
              }
          }
          f = f.return;
        } while (f !== null);
      }
      Sk(c);
    } catch (na) {
      b = na;
      Y === c && c !== null && (Y = c = c.return);
      continue;
    }
    break;
  } while (1);
}
function Jk() {
  var a = mk.current;
  mk.current = Rh;
  return a === null ? Rh : a;
}
function tj() {
  if (T2 === 0 || T2 === 3 || T2 === 2)
    T2 = 4;
  Q2 === null || (rh & 268435455) === 0 && (qk & 268435455) === 0 || Ck(Q2, Z);
}
function Ik(a, b) {
  var c = K2;
  K2 |= 2;
  var d = Jk();
  if (Q2 !== a || Z !== b)
    uk = null, Kk(a, b);
  do
    try {
      Tk();
      break;
    } catch (e) {
      Mk(a, e);
    }
  while (1);
  $g();
  K2 = c;
  mk.current = d;
  if (Y !== null)
    throw Error(p2(261));
  Q2 = null;
  Z = 0;
  return T2;
}
function Tk() {
  for (;Y !== null; )
    Uk(Y);
}
function Lk() {
  for (;Y !== null && !cc(); )
    Uk(Y);
}
function Uk(a) {
  var b = Vk(a.alternate, a, fj);
  a.memoizedProps = a.pendingProps;
  b === null ? Sk(a) : Y = b;
  nk.current = null;
}
function Sk(a) {
  var b = a;
  do {
    var c = b.alternate;
    a = b.return;
    if ((b.flags & 32768) === 0) {
      if (c = Ej(c, b, fj), c !== null) {
        Y = c;
        return;
      }
    } else {
      c = Ij(c, b);
      if (c !== null) {
        c.flags &= 32767;
        Y = c;
        return;
      }
      if (a !== null)
        a.flags |= 32768, a.subtreeFlags = 0, a.deletions = null;
      else {
        T2 = 6;
        Y = null;
        return;
      }
    }
    b = b.sibling;
    if (b !== null) {
      Y = b;
      return;
    }
    Y = b = a;
  } while (b !== null);
  T2 === 0 && (T2 = 5);
}
function Pk(a, b, c) {
  var d = C2, e = ok.transition;
  try {
    ok.transition = null, C2 = 1, Wk(a, b, c, d);
  } finally {
    ok.transition = e, C2 = d;
  }
  return null;
}
function Wk(a, b, c, d) {
  do
    Hk();
  while (wk !== null);
  if ((K2 & 6) !== 0)
    throw Error(p2(327));
  c = a.finishedWork;
  var e = a.finishedLanes;
  if (c === null)
    return null;
  a.finishedWork = null;
  a.finishedLanes = 0;
  if (c === a.current)
    throw Error(p2(177));
  a.callbackNode = null;
  a.callbackPriority = 0;
  var f = c.lanes | c.childLanes;
  Bc(a, f);
  a === Q2 && (Y = Q2 = null, Z = 0);
  (c.subtreeFlags & 2064) === 0 && (c.flags & 2064) === 0 || vk || (vk = true, Fk(hc, function() {
    Hk();
    return null;
  }));
  f = (c.flags & 15990) !== 0;
  if ((c.subtreeFlags & 15990) !== 0 || f) {
    f = ok.transition;
    ok.transition = null;
    var g = C2;
    C2 = 1;
    var h = K2;
    K2 |= 4;
    nk.current = null;
    Oj(a, c);
    dk(c, a);
    Oe(Df);
    dd = !!Cf;
    Df = Cf = null;
    a.current = c;
    hk(c, a, e);
    dc();
    K2 = h;
    C2 = g;
    ok.transition = f;
  } else
    a.current = c;
  vk && (vk = false, wk = a, xk = e);
  f = a.pendingLanes;
  f === 0 && (Ri = null);
  mc(c.stateNode, d);
  Dk(a, B2());
  if (b !== null)
    for (d = a.onRecoverableError, c = 0;c < b.length; c++)
      e = b[c], d(e.value, { componentStack: e.stack, digest: e.digest });
  if (Oi)
    throw Oi = false, a = Pi, Pi = null, a;
  (xk & 1) !== 0 && a.tag !== 0 && Hk();
  f = a.pendingLanes;
  (f & 1) !== 0 ? a === zk ? yk++ : (yk = 0, zk = a) : yk = 0;
  jg();
  return null;
}
function Hk() {
  if (wk !== null) {
    var a = Dc(xk), b = ok.transition, c = C2;
    try {
      ok.transition = null;
      C2 = 16 > a ? 16 : a;
      if (wk === null)
        var d = false;
      else {
        a = wk;
        wk = null;
        xk = 0;
        if ((K2 & 6) !== 0)
          throw Error(p2(331));
        var e = K2;
        K2 |= 4;
        for (V2 = a.current;V2 !== null; ) {
          var f = V2, g = f.child;
          if ((V2.flags & 16) !== 0) {
            var h = f.deletions;
            if (h !== null) {
              for (var k = 0;k < h.length; k++) {
                var l = h[k];
                for (V2 = l;V2 !== null; ) {
                  var m = V2;
                  switch (m.tag) {
                    case 0:
                    case 11:
                    case 15:
                      Pj(8, m, f);
                  }
                  var q = m.child;
                  if (q !== null)
                    q.return = m, V2 = q;
                  else
                    for (;V2 !== null; ) {
                      m = V2;
                      var r = m.sibling, y = m.return;
                      Sj(m);
                      if (m === l) {
                        V2 = null;
                        break;
                      }
                      if (r !== null) {
                        r.return = y;
                        V2 = r;
                        break;
                      }
                      V2 = y;
                    }
                }
              }
              var n = f.alternate;
              if (n !== null) {
                var t = n.child;
                if (t !== null) {
                  n.child = null;
                  do {
                    var J = t.sibling;
                    t.sibling = null;
                    t = J;
                  } while (t !== null);
                }
              }
              V2 = f;
            }
          }
          if ((f.subtreeFlags & 2064) !== 0 && g !== null)
            g.return = f, V2 = g;
          else
            b:
              for (;V2 !== null; ) {
                f = V2;
                if ((f.flags & 2048) !== 0)
                  switch (f.tag) {
                    case 0:
                    case 11:
                    case 15:
                      Pj(9, f, f.return);
                  }
                var x = f.sibling;
                if (x !== null) {
                  x.return = f.return;
                  V2 = x;
                  break b;
                }
                V2 = f.return;
              }
        }
        var w = a.current;
        for (V2 = w;V2 !== null; ) {
          g = V2;
          var u = g.child;
          if ((g.subtreeFlags & 2064) !== 0 && u !== null)
            u.return = g, V2 = u;
          else
            b:
              for (g = w;V2 !== null; ) {
                h = V2;
                if ((h.flags & 2048) !== 0)
                  try {
                    switch (h.tag) {
                      case 0:
                      case 11:
                      case 15:
                        Qj(9, h);
                    }
                  } catch (na) {
                    W2(h, h.return, na);
                  }
                if (h === g) {
                  V2 = null;
                  break b;
                }
                var F = h.sibling;
                if (F !== null) {
                  F.return = h.return;
                  V2 = F;
                  break b;
                }
                V2 = h.return;
              }
        }
        K2 = e;
        jg();
        if (lc && typeof lc.onPostCommitFiberRoot === "function")
          try {
            lc.onPostCommitFiberRoot(kc, a);
          } catch (na) {}
        d = true;
      }
      return d;
    } finally {
      C2 = c, ok.transition = b;
    }
  }
  return false;
}
function Xk(a, b, c) {
  b = Ji(c, b);
  b = Ni(a, b, 1);
  a = nh(a, b, 1);
  b = R2();
  a !== null && (Ac(a, 1, b), Dk(a, b));
}
function W2(a, b, c) {
  if (a.tag === 3)
    Xk(a, a, c);
  else
    for (;b !== null; ) {
      if (b.tag === 3) {
        Xk(b, a, c);
        break;
      } else if (b.tag === 1) {
        var d = b.stateNode;
        if (typeof b.type.getDerivedStateFromError === "function" || typeof d.componentDidCatch === "function" && (Ri === null || !Ri.has(d))) {
          a = Ji(c, a);
          a = Qi(b, a, 1);
          b = nh(b, a, 1);
          a = R2();
          b !== null && (Ac(b, 1, a), Dk(b, a));
          break;
        }
      }
      b = b.return;
    }
}
function Ti(a, b, c) {
  var d = a.pingCache;
  d !== null && d.delete(b);
  b = R2();
  a.pingedLanes |= a.suspendedLanes & c;
  Q2 === a && (Z & c) === c && (T2 === 4 || T2 === 3 && (Z & 130023424) === Z && 500 > B2() - fk ? Kk(a, 0) : rk |= c);
  Dk(a, b);
}
function Yk(a, b) {
  b === 0 && ((a.mode & 1) === 0 ? b = 1 : (b = sc, sc <<= 1, (sc & 130023424) === 0 && (sc = 4194304)));
  var c = R2();
  a = ih(a, b);
  a !== null && (Ac(a, b, c), Dk(a, c));
}
function uj(a) {
  var b = a.memoizedState, c = 0;
  b !== null && (c = b.retryLane);
  Yk(a, c);
}
function bk(a, b) {
  var c = 0;
  switch (a.tag) {
    case 13:
      var d = a.stateNode;
      var e = a.memoizedState;
      e !== null && (c = e.retryLane);
      break;
    case 19:
      d = a.stateNode;
      break;
    default:
      throw Error(p2(314));
  }
  d !== null && d.delete(b);
  Yk(a, c);
}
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
  if (typeof a === "function")
    return aj(a) ? 1 : 0;
  if (a !== undefined && a !== null) {
    a = a.$$typeof;
    if (a === Da)
      return 11;
    if (a === Ga)
      return 14;
  }
  return 2;
}
function Pg(a, b) {
  var c = a.alternate;
  c === null ? (c = Bg(a.tag, b, a.key, a.mode), c.elementType = a.elementType, c.type = a.type, c.stateNode = a.stateNode, c.alternate = a, a.alternate = c) : (c.pendingProps = b, c.type = a.type, c.flags = 0, c.subtreeFlags = 0, c.deletions = null);
  c.flags = a.flags & 14680064;
  c.childLanes = a.childLanes;
  c.lanes = a.lanes;
  c.child = a.child;
  c.memoizedProps = a.memoizedProps;
  c.memoizedState = a.memoizedState;
  c.updateQueue = a.updateQueue;
  b = a.dependencies;
  c.dependencies = b === null ? null : { lanes: b.lanes, firstContext: b.firstContext };
  c.sibling = a.sibling;
  c.index = a.index;
  c.ref = a.ref;
  return c;
}
function Rg(a, b, c, d, e, f) {
  var g = 2;
  d = a;
  if (typeof a === "function")
    aj(a) && (g = 1);
  else if (typeof a === "string")
    g = 5;
  else
    a:
      switch (a) {
        case ya:
          return Tg(c.children, e, f, b);
        case za:
          g = 8;
          e |= 8;
          break;
        case Aa:
          return a = Bg(12, c, b, e | 2), a.elementType = Aa, a.lanes = f, a;
        case Ea:
          return a = Bg(13, c, b, e), a.elementType = Ea, a.lanes = f, a;
        case Fa:
          return a = Bg(19, c, b, e), a.elementType = Fa, a.lanes = f, a;
        case Ia:
          return pj(c, e, f, b);
        default:
          if (typeof a === "object" && a !== null)
            switch (a.$$typeof) {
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
          throw Error(p2(130, a == null ? a : typeof a, ""));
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
  a.stateNode = { isHidden: false };
  return a;
}
function Qg(a, b, c) {
  a = Bg(6, a, null, b);
  a.lanes = c;
  return a;
}
function Sg(a, b, c) {
  b = Bg(4, a.children !== null ? a.children : [], a.key, b);
  b.lanes = c;
  b.stateNode = { containerInfo: a.containerInfo, pendingChildren: null, implementation: a.implementation };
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
  b === 1 ? (b = 1, f === true && (b |= 8)) : b = 0;
  f = Bg(3, null, null, b);
  a.current = f;
  f.stateNode = a;
  f.memoizedState = { element: d, isDehydrated: c, cache: null, transitions: null, pendingSuspenseBoundaries: null };
  kh(f);
  return a;
}
function cl(a, b, c) {
  var d = 3 < arguments.length && arguments[3] !== undefined ? arguments[3] : null;
  return { $$typeof: wa, key: d == null ? null : "" + d, children: a, containerInfo: b, implementation: c };
}
function dl(a) {
  if (!a)
    return Vf;
  a = a._reactInternals;
  a: {
    if (Vb(a) !== a || a.tag !== 1)
      throw Error(p2(170));
    var b = a;
    do {
      switch (b.tag) {
        case 3:
          b = b.stateNode.context;
          break a;
        case 1:
          if (Zf(b.type)) {
            b = b.stateNode.__reactInternalMemoizedMergedChildContext;
            break a;
          }
      }
      b = b.return;
    } while (b !== null);
    throw Error(p2(171));
  }
  if (a.tag === 1) {
    var c = a.type;
    if (Zf(c))
      return bg(a, c, b);
  }
  return b;
}
function el(a, b, c, d, e, f, g, h, k) {
  a = bl(c, d, true, a, e, f, g, h, k);
  a.context = dl(null);
  c = a.current;
  d = R2();
  e = yi(c);
  f = mh(d, e);
  f.callback = b !== undefined && b !== null ? b : null;
  nh(c, f, e);
  a.current.lanes = e;
  Ac(a, e, d);
  Dk(a, d);
  return a;
}
function fl(a, b, c, d) {
  var e = b.current, f = R2(), g = yi(e);
  c = dl(c);
  b.context === null ? b.context = c : b.pendingContext = c;
  b = mh(f, g);
  b.payload = { element: a };
  d = d === undefined ? null : d;
  d !== null && (b.callback = d);
  a = nh(e, b, g);
  a !== null && (gi(a, e, g, f), oh(a, e, g));
  return g;
}
function gl(a) {
  a = a.current;
  if (!a.child)
    return null;
  switch (a.child.tag) {
    case 5:
      return a.child.stateNode;
    default:
      return a.child.stateNode;
  }
}
function hl(a, b) {
  a = a.memoizedState;
  if (a !== null && a.dehydrated !== null) {
    var c = a.retryLane;
    a.retryLane = c !== 0 && c < b ? c : b;
  }
}
function il(a, b) {
  hl(a, b);
  (a = a.alternate) && hl(a, b);
}
function jl() {
  return null;
}
function ll(a) {
  this._internalRoot = a;
}
function ml(a) {
  this._internalRoot = a;
}
function nl(a) {
  return !(!a || a.nodeType !== 1 && a.nodeType !== 9 && a.nodeType !== 11);
}
function ol(a) {
  return !(!a || a.nodeType !== 1 && a.nodeType !== 9 && a.nodeType !== 11 && (a.nodeType !== 8 || a.nodeValue !== " react-mount-point-unstable "));
}
function pl() {}
function ql(a, b, c, d, e) {
  if (e) {
    if (typeof d === "function") {
      var f = d;
      d = function() {
        var a = gl(g);
        f.call(a);
      };
    }
    var g = el(b, d, a, 0, null, false, false, "", pl);
    a._reactRootContainer = g;
    a[uf] = g.current;
    sf(a.nodeType === 8 ? a.parentNode : a);
    Rk();
    return g;
  }
  for (;e = a.lastChild; )
    a.removeChild(e);
  if (typeof d === "function") {
    var h = d;
    d = function() {
      var a = gl(k);
      h.call(a);
    };
  }
  var k = bl(a, 0, false, null, null, false, false, "", pl);
  a._reactRootContainer = k;
  a[uf] = k.current;
  sf(a.nodeType === 8 ? a.parentNode : a);
  Rk(function() {
    fl(b, k, c, d);
  });
  return k;
}
function rl(a, b, c, d, e) {
  var f = c._reactRootContainer;
  if (f) {
    var g = f;
    if (typeof e === "function") {
      var h = e;
      e = function() {
        var a = gl(g);
        h.call(a);
      };
    }
    fl(b, g, a, e);
  } else
    g = ql(c, b, a, e, d);
  return gl(g);
}
var aa, ca, da, ea, ia, ja, ka, la, ma, z2, ra, ua, va, wa, ya, za, Aa, Ba, Ca, Da, Ea, Fa, Ga, Ha, Ia, Ja, A2, La, Na, eb, mb, nb, pb, qb, tb, wb, yb, zb, Ab, Ib, Lb, Mb, Ob, Pb, Qb, Rb, Sb, ac, bc, cc, dc, B2, ec, fc, gc, hc, ic, jc, kc, lc, oc, pc, qc, rc, sc, C2, Ec, Fc, Gc, Hc, Ic, Jc, Kc, Lc, Mc, Nc, Oc, Pc, Qc, Rc, cd, dd, id, kd, ld, md, sd, td, ud, vd, wd, xd, yd, Ad, Bd, Cd, Dd, Ed, Fd, Gd, Hd, Id, Jd, Kd, Ld, Md, Nd, Od, Qd, Rd, Sd, Td, Ud, Vd, Wd, Xd, Yd, Zd, $d, ae, be, ce, de, ee, fe, ie, le, pe, qe, we, xe, ye, ze, He, Pe, Qe, Re, Se, Te, We, Xe, Ye, $e, af, bf, cf, df, ef, hf, jf, kf, gf, lf, mf, rf, xf, yf, Cf, Df, Ff, Gf, Hf, Jf, Nf, Of, Pf, uf, of, Qf, Rf, Sf, Tf, Vf, H2, Wf, Xf, eg, fg, gg, kg, lg, mg, ng, og, pg, qg, rg, sg, xg, yg, I2, zg, Kg, Ug, Vg, Wg, Xg, Yg, Zg, fh, jh, th, uh, vh, wh, L2, Dh, Fh, Gh, Hh, M2, N2, O2, Ih, Jh, Kh, Lh, Rh, Oh, Ph, Qh, Ei, Mi, Wi, dh, mj, zj, Aj, Bj, Cj, Jj, U2, Kj, V2, Nj, X2, Xj, lk, mk, nk, ok, K2, Q2, Y, Z, fj, ej, T2, pk, rh, qk, rk, sk, tk, fk, Gj, uk, Oi, Pi, Ri, vk, wk, xk, yk, zk, Ak, Bk, Vk, kl, sl, tl, ul, vl, $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED2, $createPortal = function(a, b) {
  var c = 2 < arguments.length && arguments[2] !== undefined ? arguments[2] : null;
  if (!nl(b))
    throw Error(p2(200));
  return cl(a, b, null, c);
}, $createRoot = function(a, b) {
  if (!nl(a))
    throw Error(p2(299));
  var c = false, d = "", e = kl;
  b !== null && b !== undefined && (b.unstable_strictMode === true && (c = true), b.identifierPrefix !== undefined && (d = b.identifierPrefix), b.onRecoverableError !== undefined && (e = b.onRecoverableError));
  b = bl(a, 1, false, null, null, c, false, d, e);
  a[uf] = b.current;
  sf(a.nodeType === 8 ? a.parentNode : a);
  return new ll(b);
}, $findDOMNode = function(a) {
  if (a == null)
    return null;
  if (a.nodeType === 1)
    return a;
  var b = a._reactInternals;
  if (b === undefined) {
    if (typeof a.render === "function")
      throw Error(p2(188));
    a = Object.keys(a).join(",");
    throw Error(p2(268, a));
  }
  a = Zb(b);
  a = a === null ? null : a.stateNode;
  return a;
}, $flushSync = function(a) {
  return Rk(a);
}, $hydrate = function(a, b, c) {
  if (!ol(b))
    throw Error(p2(200));
  return rl(null, a, b, true, c);
}, $hydrateRoot = function(a, b, c) {
  if (!nl(a))
    throw Error(p2(405));
  var d = c != null && c.hydratedSources || null, e = false, f = "", g = kl;
  c !== null && c !== undefined && (c.unstable_strictMode === true && (e = true), c.identifierPrefix !== undefined && (f = c.identifierPrefix), c.onRecoverableError !== undefined && (g = c.onRecoverableError));
  b = el(b, null, a, 1, c != null ? c : null, e, false, f, g);
  a[uf] = b.current;
  sf(a);
  if (d)
    for (a = 0;a < d.length; a++)
      c = d[a], e = c._getVersion, e = e(c._source), b.mutableSourceEagerHydrationData == null ? b.mutableSourceEagerHydrationData = [c, e] : b.mutableSourceEagerHydrationData.push(c, e);
  return new ml(b);
}, $render = function(a, b, c) {
  if (!ol(b))
    throw Error(p2(200));
  return rl(null, a, b, false, c);
}, $unmountComponentAtNode = function(a) {
  if (!ol(a))
    throw Error(p2(40));
  return a._reactRootContainer ? (Rk(function() {
    rl(null, null, a, false, function() {
      a._reactRootContainer = null;
      a[uf] = null;
    });
  }), true) : false;
}, $unstable_batchedUpdates, $unstable_renderSubtreeIntoContainer = function(a, b, c, d) {
  if (!ol(c))
    throw Error(p2(200));
  if (a == null || a._reactInternals === undefined)
    throw Error(p2(38));
  return rl(a, b, c, false, d);
}, $version2 = "18.3.1-next-f1338f8080-20240426";
var init_react_dom_production_min = __esm(() => {
  aa = __toESM(require_react());
  ca = __toESM(require_scheduler());
  da = new Set;
  ea = {};
  ia = !(typeof window === "undefined" || typeof window.document === "undefined" || typeof window.document.createElement === "undefined");
  ja = Object.prototype.hasOwnProperty;
  ka = /^[:A-Z_a-z\u00C0-\u00D6\u00D8-\u00F6\u00F8-\u02FF\u0370-\u037D\u037F-\u1FFF\u200C-\u200D\u2070-\u218F\u2C00-\u2FEF\u3001-\uD7FF\uF900-\uFDCF\uFDF0-\uFFFD][:A-Z_a-z\u00C0-\u00D6\u00D8-\u00F6\u00F8-\u02FF\u0370-\u037D\u037F-\u1FFF\u200C-\u200D\u2070-\u218F\u2C00-\u2FEF\u3001-\uD7FF\uF900-\uFDCF\uFDF0-\uFFFD\-.0-9\u00B7\u0300-\u036F\u203F-\u2040]*$/;
  la = {};
  ma = {};
  z2 = {};
  "children dangerouslySetInnerHTML defaultValue defaultChecked innerHTML suppressContentEditableWarning suppressHydrationWarning style".split(" ").forEach(function(a) {
    z2[a] = new v2(a, 0, false, a, null, false, false);
  });
  [["acceptCharset", "accept-charset"], ["className", "class"], ["htmlFor", "for"], ["httpEquiv", "http-equiv"]].forEach(function(a) {
    var b = a[0];
    z2[b] = new v2(b, 1, false, a[1], null, false, false);
  });
  ["contentEditable", "draggable", "spellCheck", "value"].forEach(function(a) {
    z2[a] = new v2(a, 2, false, a.toLowerCase(), null, false, false);
  });
  ["autoReverse", "externalResourcesRequired", "focusable", "preserveAlpha"].forEach(function(a) {
    z2[a] = new v2(a, 2, false, a, null, false, false);
  });
  "allowFullScreen async autoFocus autoPlay controls default defer disabled disablePictureInPicture disableRemotePlayback formNoValidate hidden loop noModule noValidate open playsInline readOnly required reversed scoped seamless itemScope".split(" ").forEach(function(a) {
    z2[a] = new v2(a, 3, false, a.toLowerCase(), null, false, false);
  });
  ["checked", "multiple", "muted", "selected"].forEach(function(a) {
    z2[a] = new v2(a, 3, true, a, null, false, false);
  });
  ["capture", "download"].forEach(function(a) {
    z2[a] = new v2(a, 4, false, a, null, false, false);
  });
  ["cols", "rows", "size", "span"].forEach(function(a) {
    z2[a] = new v2(a, 6, false, a, null, false, false);
  });
  ["rowSpan", "start"].forEach(function(a) {
    z2[a] = new v2(a, 5, false, a.toLowerCase(), null, false, false);
  });
  ra = /[\-:]([a-z])/g;
  "accent-height alignment-baseline arabic-form baseline-shift cap-height clip-path clip-rule color-interpolation color-interpolation-filters color-profile color-rendering dominant-baseline enable-background fill-opacity fill-rule flood-color flood-opacity font-family font-size font-size-adjust font-stretch font-style font-variant font-weight glyph-name glyph-orientation-horizontal glyph-orientation-vertical horiz-adv-x horiz-origin-x image-rendering letter-spacing lighting-color marker-end marker-mid marker-start overline-position overline-thickness paint-order panose-1 pointer-events rendering-intent shape-rendering stop-color stop-opacity strikethrough-position strikethrough-thickness stroke-dasharray stroke-dashoffset stroke-linecap stroke-linejoin stroke-miterlimit stroke-opacity stroke-width text-anchor text-decoration text-rendering underline-position underline-thickness unicode-bidi unicode-range units-per-em v-alphabetic v-hanging v-ideographic v-mathematical vector-effect vert-adv-y vert-origin-x vert-origin-y word-spacing writing-mode xmlns:xlink x-height".split(" ").forEach(function(a) {
    var b = a.replace(ra, sa);
    z2[b] = new v2(b, 1, false, a, null, false, false);
  });
  "xlink:actuate xlink:arcrole xlink:role xlink:show xlink:title xlink:type".split(" ").forEach(function(a) {
    var b = a.replace(ra, sa);
    z2[b] = new v2(b, 1, false, a, "http://www.w3.org/1999/xlink", false, false);
  });
  ["xml:base", "xml:lang", "xml:space"].forEach(function(a) {
    var b = a.replace(ra, sa);
    z2[b] = new v2(b, 1, false, a, "http://www.w3.org/XML/1998/namespace", false, false);
  });
  ["tabIndex", "crossOrigin"].forEach(function(a) {
    z2[a] = new v2(a, 1, false, a.toLowerCase(), null, false, false);
  });
  z2.xlinkHref = new v2("xlinkHref", 1, false, "xlink:href", "http://www.w3.org/1999/xlink", true, false);
  ["src", "href", "action", "formAction"].forEach(function(a) {
    z2[a] = new v2(a, 1, false, a.toLowerCase(), null, true, true);
  });
  ua = aa.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED;
  va = Symbol.for("react.element");
  wa = Symbol.for("react.portal");
  ya = Symbol.for("react.fragment");
  za = Symbol.for("react.strict_mode");
  Aa = Symbol.for("react.profiler");
  Ba = Symbol.for("react.provider");
  Ca = Symbol.for("react.context");
  Da = Symbol.for("react.forward_ref");
  Ea = Symbol.for("react.suspense");
  Fa = Symbol.for("react.suspense_list");
  Ga = Symbol.for("react.memo");
  Ha = Symbol.for("react.lazy");
  Symbol.for("react.scope");
  Symbol.for("react.debug_trace_mode");
  Ia = Symbol.for("react.offscreen");
  Symbol.for("react.legacy_hidden");
  Symbol.for("react.cache");
  Symbol.for("react.tracing_marker");
  Ja = Symbol.iterator;
  A2 = Object.assign;
  Na = false;
  eb = Array.isArray;
  nb = function(a) {
    return typeof MSApp !== "undefined" && MSApp.execUnsafeLocalFunction ? function(b, c, d, e) {
      MSApp.execUnsafeLocalFunction(function() {
        return a(b, c, d, e);
      });
    } : a;
  }(function(a, b) {
    if (a.namespaceURI !== "http://www.w3.org/2000/svg" || "innerHTML" in a)
      a.innerHTML = b;
    else {
      mb = mb || document.createElement("div");
      mb.innerHTML = "<svg>" + b.valueOf().toString() + "</svg>";
      for (b = mb.firstChild;a.firstChild; )
        a.removeChild(a.firstChild);
      for (;b.firstChild; )
        a.appendChild(b.firstChild);
    }
  });
  pb = {
    animationIterationCount: true,
    aspectRatio: true,
    borderImageOutset: true,
    borderImageSlice: true,
    borderImageWidth: true,
    boxFlex: true,
    boxFlexGroup: true,
    boxOrdinalGroup: true,
    columnCount: true,
    columns: true,
    flex: true,
    flexGrow: true,
    flexPositive: true,
    flexShrink: true,
    flexNegative: true,
    flexOrder: true,
    gridArea: true,
    gridRow: true,
    gridRowEnd: true,
    gridRowSpan: true,
    gridRowStart: true,
    gridColumn: true,
    gridColumnEnd: true,
    gridColumnSpan: true,
    gridColumnStart: true,
    fontWeight: true,
    lineClamp: true,
    lineHeight: true,
    opacity: true,
    order: true,
    orphans: true,
    tabSize: true,
    widows: true,
    zIndex: true,
    zoom: true,
    fillOpacity: true,
    floodOpacity: true,
    stopOpacity: true,
    strokeDasharray: true,
    strokeDashoffset: true,
    strokeMiterlimit: true,
    strokeOpacity: true,
    strokeWidth: true
  };
  qb = ["Webkit", "ms", "Moz", "O"];
  Object.keys(pb).forEach(function(a) {
    qb.forEach(function(b) {
      b = b + a.charAt(0).toUpperCase() + a.substring(1);
      pb[b] = pb[a];
    });
  });
  tb = A2({ menuitem: true }, { area: true, base: true, br: true, col: true, embed: true, hr: true, img: true, input: true, keygen: true, link: true, meta: true, param: true, source: true, track: true, wbr: true });
  wb = null;
  yb = null;
  zb = null;
  Ab = null;
  Ib = false;
  Lb = false;
  if (ia)
    try {
      Mb = {};
      Object.defineProperty(Mb, "passive", { get: function() {
        Lb = true;
      } });
      window.addEventListener("test", Mb, Mb);
      window.removeEventListener("test", Mb, Mb);
    } catch (a) {
      Lb = false;
    }
  Ob = false;
  Pb = null;
  Qb = false;
  Rb = null;
  Sb = { onError: function(a) {
    Ob = true;
    Pb = a;
  } };
  ac = ca.unstable_scheduleCallback;
  bc = ca.unstable_cancelCallback;
  cc = ca.unstable_shouldYield;
  dc = ca.unstable_requestPaint;
  B2 = ca.unstable_now;
  ec = ca.unstable_getCurrentPriorityLevel;
  fc = ca.unstable_ImmediatePriority;
  gc = ca.unstable_UserBlockingPriority;
  hc = ca.unstable_NormalPriority;
  ic = ca.unstable_LowPriority;
  jc = ca.unstable_IdlePriority;
  kc = null;
  lc = null;
  oc = Math.clz32 ? Math.clz32 : nc;
  pc = Math.log;
  qc = Math.LN2;
  rc = 64;
  sc = 4194304;
  C2 = 0;
  Jc = false;
  Kc = [];
  Lc = null;
  Mc = null;
  Nc = null;
  Oc = new Map;
  Pc = new Map;
  Qc = [];
  Rc = "mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset submit".split(" ");
  cd = ua.ReactCurrentBatchConfig;
  dd = true;
  id = null;
  kd = null;
  ld = null;
  md = null;
  sd = { eventPhase: 0, bubbles: 0, cancelable: 0, timeStamp: function(a) {
    return a.timeStamp || Date.now();
  }, defaultPrevented: 0, isTrusted: 0 };
  td = rd(sd);
  ud = A2({}, sd, { view: 0, detail: 0 });
  vd = rd(ud);
  Ad = A2({}, ud, { screenX: 0, screenY: 0, clientX: 0, clientY: 0, pageX: 0, pageY: 0, ctrlKey: 0, shiftKey: 0, altKey: 0, metaKey: 0, getModifierState: zd, button: 0, buttons: 0, relatedTarget: function(a) {
    return a.relatedTarget === undefined ? a.fromElement === a.srcElement ? a.toElement : a.fromElement : a.relatedTarget;
  }, movementX: function(a) {
    if ("movementX" in a)
      return a.movementX;
    a !== yd && (yd && a.type === "mousemove" ? (wd = a.screenX - yd.screenX, xd = a.screenY - yd.screenY) : xd = wd = 0, yd = a);
    return wd;
  }, movementY: function(a) {
    return "movementY" in a ? a.movementY : xd;
  } });
  Bd = rd(Ad);
  Cd = A2({}, Ad, { dataTransfer: 0 });
  Dd = rd(Cd);
  Ed = A2({}, ud, { relatedTarget: 0 });
  Fd = rd(Ed);
  Gd = A2({}, sd, { animationName: 0, elapsedTime: 0, pseudoElement: 0 });
  Hd = rd(Gd);
  Id = A2({}, sd, { clipboardData: function(a) {
    return "clipboardData" in a ? a.clipboardData : window.clipboardData;
  } });
  Jd = rd(Id);
  Kd = A2({}, sd, { data: 0 });
  Ld = rd(Kd);
  Md = {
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
  Nd = {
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
  Od = { Alt: "altKey", Control: "ctrlKey", Meta: "metaKey", Shift: "shiftKey" };
  Qd = A2({}, ud, { key: function(a) {
    if (a.key) {
      var b = Md[a.key] || a.key;
      if (b !== "Unidentified")
        return b;
    }
    return a.type === "keypress" ? (a = od(a), a === 13 ? "Enter" : String.fromCharCode(a)) : a.type === "keydown" || a.type === "keyup" ? Nd[a.keyCode] || "Unidentified" : "";
  }, code: 0, location: 0, ctrlKey: 0, shiftKey: 0, altKey: 0, metaKey: 0, repeat: 0, locale: 0, getModifierState: zd, charCode: function(a) {
    return a.type === "keypress" ? od(a) : 0;
  }, keyCode: function(a) {
    return a.type === "keydown" || a.type === "keyup" ? a.keyCode : 0;
  }, which: function(a) {
    return a.type === "keypress" ? od(a) : a.type === "keydown" || a.type === "keyup" ? a.keyCode : 0;
  } });
  Rd = rd(Qd);
  Sd = A2({}, Ad, { pointerId: 0, width: 0, height: 0, pressure: 0, tangentialPressure: 0, tiltX: 0, tiltY: 0, twist: 0, pointerType: 0, isPrimary: 0 });
  Td = rd(Sd);
  Ud = A2({}, ud, { touches: 0, targetTouches: 0, changedTouches: 0, altKey: 0, metaKey: 0, ctrlKey: 0, shiftKey: 0, getModifierState: zd });
  Vd = rd(Ud);
  Wd = A2({}, sd, { propertyName: 0, elapsedTime: 0, pseudoElement: 0 });
  Xd = rd(Wd);
  Yd = A2({}, Ad, {
    deltaX: function(a) {
      return "deltaX" in a ? a.deltaX : "wheelDeltaX" in a ? -a.wheelDeltaX : 0;
    },
    deltaY: function(a) {
      return "deltaY" in a ? a.deltaY : "wheelDeltaY" in a ? -a.wheelDeltaY : "wheelDelta" in a ? -a.wheelDelta : 0;
    },
    deltaZ: 0,
    deltaMode: 0
  });
  Zd = rd(Yd);
  $d = [9, 13, 27, 32];
  ae = ia && "CompositionEvent" in window;
  be = null;
  ia && "documentMode" in document && (be = document.documentMode);
  ce = ia && "TextEvent" in window && !be;
  de = ia && (!ae || be && 8 < be && 11 >= be);
  ee = String.fromCharCode(32);
  fe = false;
  ie = false;
  le = { color: true, date: true, datetime: true, "datetime-local": true, email: true, month: true, number: true, password: true, range: true, search: true, tel: true, text: true, time: true, url: true, week: true };
  pe = null;
  qe = null;
  we = false;
  if (ia) {
    if (ia) {
      ye = "oninput" in document;
      if (!ye) {
        ze = document.createElement("div");
        ze.setAttribute("oninput", "return;");
        ye = typeof ze.oninput === "function";
      }
      xe = ye;
    } else
      xe = false;
    we = xe && (!document.documentMode || 9 < document.documentMode);
  }
  He = typeof Object.is === "function" ? Object.is : Ge;
  Pe = ia && "documentMode" in document && 11 >= document.documentMode;
  Qe = null;
  Re = null;
  Se = null;
  Te = false;
  We = { animationend: Ve("Animation", "AnimationEnd"), animationiteration: Ve("Animation", "AnimationIteration"), animationstart: Ve("Animation", "AnimationStart"), transitionend: Ve("Transition", "TransitionEnd") };
  Xe = {};
  Ye = {};
  ia && (Ye = document.createElement("div").style, ("AnimationEvent" in window) || (delete We.animationend.animation, delete We.animationiteration.animation, delete We.animationstart.animation), ("TransitionEvent" in window) || delete We.transitionend.transition);
  $e = Ze("animationend");
  af = Ze("animationiteration");
  bf = Ze("animationstart");
  cf = Ze("transitionend");
  df = new Map;
  ef = "abort auxClick cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");
  for (gf = 0;gf < ef.length; gf++) {
    hf = ef[gf], jf = hf.toLowerCase(), kf = hf[0].toUpperCase() + hf.slice(1);
    ff(jf, "on" + kf);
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
  fa("onBeforeInput", ["compositionend", "keypress", "textInput", "paste"]);
  fa("onCompositionEnd", "compositionend focusout keydown keypress keyup mousedown".split(" "));
  fa("onCompositionStart", "compositionstart focusout keydown keypress keyup mousedown".split(" "));
  fa("onCompositionUpdate", "compositionupdate focusout keydown keypress keyup mousedown".split(" "));
  lf = "abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" ");
  mf = new Set("cancel close invalid load scroll toggle".split(" ").concat(lf));
  rf = "_reactListening" + Math.random().toString(36).slice(2);
  xf = /\r\n?/g;
  yf = /\u0000|\uFFFD/g;
  Cf = null;
  Df = null;
  Ff = typeof setTimeout === "function" ? setTimeout : undefined;
  Gf = typeof clearTimeout === "function" ? clearTimeout : undefined;
  Hf = typeof Promise === "function" ? Promise : undefined;
  Jf = typeof queueMicrotask === "function" ? queueMicrotask : typeof Hf !== "undefined" ? function(a) {
    return Hf.resolve(null).then(a).catch(If);
  } : Ff;
  Nf = Math.random().toString(36).slice(2);
  Of = "__reactFiber$" + Nf;
  Pf = "__reactProps$" + Nf;
  uf = "__reactContainer$" + Nf;
  of = "__reactEvents$" + Nf;
  Qf = "__reactListeners$" + Nf;
  Rf = "__reactHandles$" + Nf;
  Sf = [];
  Tf = -1;
  Vf = {};
  H2 = Uf(Vf);
  Wf = Uf(false);
  Xf = Vf;
  eg = null;
  fg = false;
  gg = false;
  kg = [];
  lg = 0;
  mg = null;
  ng = 0;
  og = [];
  pg = 0;
  qg = null;
  rg = 1;
  sg = "";
  xg = null;
  yg = null;
  I2 = false;
  zg = null;
  Kg = ua.ReactCurrentBatchConfig;
  Ug = Og(true);
  Vg = Og(false);
  Wg = Uf(null);
  Xg = null;
  Yg = null;
  Zg = null;
  fh = null;
  jh = false;
  th = {};
  uh = Uf(th);
  vh = Uf(th);
  wh = Uf(th);
  L2 = Uf(0);
  Dh = [];
  Fh = ua.ReactCurrentDispatcher;
  Gh = ua.ReactCurrentBatchConfig;
  Hh = 0;
  M2 = null;
  N2 = null;
  O2 = null;
  Ih = false;
  Jh = false;
  Kh = 0;
  Lh = 0;
  Rh = { readContext: eh, useCallback: P2, useContext: P2, useEffect: P2, useImperativeHandle: P2, useInsertionEffect: P2, useLayoutEffect: P2, useMemo: P2, useReducer: P2, useRef: P2, useState: P2, useDebugValue: P2, useDeferredValue: P2, useTransition: P2, useMutableSource: P2, useSyncExternalStore: P2, useId: P2, unstable_isNewReconciler: false };
  Oh = { readContext: eh, useCallback: function(a, b) {
    Th().memoizedState = [a, b === undefined ? null : b];
    return a;
  }, useContext: eh, useEffect: mi, useImperativeHandle: function(a, b, c) {
    c = c !== null && c !== undefined ? c.concat([a]) : null;
    return ki(4194308, 4, pi.bind(null, b, a), c);
  }, useLayoutEffect: function(a, b) {
    return ki(4194308, 4, a, b);
  }, useInsertionEffect: function(a, b) {
    return ki(4, 2, a, b);
  }, useMemo: function(a, b) {
    var c = Th();
    b = b === undefined ? null : b;
    a = a();
    c.memoizedState = [a, b];
    return a;
  }, useReducer: function(a, b, c) {
    var d = Th();
    b = c !== undefined ? c(b) : b;
    d.memoizedState = d.baseState = b;
    a = { pending: null, interleaved: null, lanes: 0, dispatch: null, lastRenderedReducer: a, lastRenderedState: b };
    d.queue = a;
    a = a.dispatch = xi.bind(null, M2, a);
    return [d.memoizedState, a];
  }, useRef: function(a) {
    var b = Th();
    a = { current: a };
    return b.memoizedState = a;
  }, useState: hi, useDebugValue: ri, useDeferredValue: function(a) {
    return Th().memoizedState = a;
  }, useTransition: function() {
    var a = hi(false), b = a[0];
    a = vi.bind(null, a[1]);
    Th().memoizedState = a;
    return [b, a];
  }, useMutableSource: function() {}, useSyncExternalStore: function(a, b, c) {
    var d = M2, e = Th();
    if (I2) {
      if (c === undefined)
        throw Error(p2(407));
      c = c();
    } else {
      c = b();
      if (Q2 === null)
        throw Error(p2(349));
      (Hh & 30) !== 0 || di(d, b, c);
    }
    e.memoizedState = c;
    var f = { value: c, getSnapshot: b };
    e.queue = f;
    mi(ai.bind(null, d, f, a), [a]);
    d.flags |= 2048;
    bi(9, ci.bind(null, d, f, c, b), undefined, null);
    return c;
  }, useId: function() {
    var a = Th(), b = Q2.identifierPrefix;
    if (I2) {
      var c = sg;
      var d = rg;
      c = (d & ~(1 << 32 - oc(d) - 1)).toString(32) + c;
      b = ":" + b + "R" + c;
      c = Kh++;
      0 < c && (b += "H" + c.toString(32));
      b += ":";
    } else
      c = Lh++, b = ":" + b + "r" + c.toString(32) + ":";
    return a.memoizedState = b;
  }, unstable_isNewReconciler: false };
  Ph = {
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
      var b = Uh();
      return ui(b, N2.memoizedState, a);
    },
    useTransition: function() {
      var a = Wh(Vh)[0], b = Uh().memoizedState;
      return [a, b];
    },
    useMutableSource: Yh,
    useSyncExternalStore: Zh,
    useId: wi,
    unstable_isNewReconciler: false
  };
  Qh = { readContext: eh, useCallback: si, useContext: eh, useEffect: $h, useImperativeHandle: qi, useInsertionEffect: ni, useLayoutEffect: oi, useMemo: ti, useReducer: Xh, useRef: ji, useState: function() {
    return Xh(Vh);
  }, useDebugValue: ri, useDeferredValue: function(a) {
    var b = Uh();
    return N2 === null ? b.memoizedState = a : ui(b, N2.memoizedState, a);
  }, useTransition: function() {
    var a = Xh(Vh)[0], b = Uh().memoizedState;
    return [a, b];
  }, useMutableSource: Yh, useSyncExternalStore: Zh, useId: wi, unstable_isNewReconciler: false };
  Ei = { isMounted: function(a) {
    return (a = a._reactInternals) ? Vb(a) === a : false;
  }, enqueueSetState: function(a, b, c) {
    a = a._reactInternals;
    var d = R2(), e = yi(a), f = mh(d, e);
    f.payload = b;
    c !== undefined && c !== null && (f.callback = c);
    b = nh(a, f, e);
    b !== null && (gi(b, a, e, d), oh(b, a, e));
  }, enqueueReplaceState: function(a, b, c) {
    a = a._reactInternals;
    var d = R2(), e = yi(a), f = mh(d, e);
    f.tag = 1;
    f.payload = b;
    c !== undefined && c !== null && (f.callback = c);
    b = nh(a, f, e);
    b !== null && (gi(b, a, e, d), oh(b, a, e));
  }, enqueueForceUpdate: function(a, b) {
    a = a._reactInternals;
    var c = R2(), d = yi(a), e = mh(c, d);
    e.tag = 2;
    b !== undefined && b !== null && (e.callback = b);
    b = nh(a, e, d);
    b !== null && (gi(b, a, d, c), oh(b, a, d));
  } };
  Mi = typeof WeakMap === "function" ? WeakMap : Map;
  Wi = ua.ReactCurrentOwner;
  dh = false;
  mj = { dehydrated: null, treeContext: null, retryLane: 0 };
  zj = function(a, b) {
    for (var c = b.child;c !== null; ) {
      if (c.tag === 5 || c.tag === 6)
        a.appendChild(c.stateNode);
      else if (c.tag !== 4 && c.child !== null) {
        c.child.return = c;
        c = c.child;
        continue;
      }
      if (c === b)
        break;
      for (;c.sibling === null; ) {
        if (c.return === null || c.return === b)
          return;
        c = c.return;
      }
      c.sibling.return = c.return;
      c = c.sibling;
    }
  };
  Aj = function() {};
  Bj = function(a, b, c, d) {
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
          e = A2({}, e, { value: undefined });
          d = A2({}, d, { value: undefined });
          f = [];
          break;
        case "textarea":
          e = gb(a, e);
          d = gb(a, d);
          f = [];
          break;
        default:
          typeof e.onClick !== "function" && typeof d.onClick === "function" && (a.onclick = Bf);
      }
      ub(c, d);
      var g;
      c = null;
      for (l in e)
        if (!d.hasOwnProperty(l) && e.hasOwnProperty(l) && e[l] != null)
          if (l === "style") {
            var h = e[l];
            for (g in h)
              h.hasOwnProperty(g) && (c || (c = {}), c[g] = "");
          } else
            l !== "dangerouslySetInnerHTML" && l !== "children" && l !== "suppressContentEditableWarning" && l !== "suppressHydrationWarning" && l !== "autoFocus" && (ea.hasOwnProperty(l) ? f || (f = []) : (f = f || []).push(l, null));
      for (l in d) {
        var k = d[l];
        h = e != null ? e[l] : undefined;
        if (d.hasOwnProperty(l) && k !== h && (k != null || h != null))
          if (l === "style")
            if (h) {
              for (g in h)
                !h.hasOwnProperty(g) || k && k.hasOwnProperty(g) || (c || (c = {}), c[g] = "");
              for (g in k)
                k.hasOwnProperty(g) && h[g] !== k[g] && (c || (c = {}), c[g] = k[g]);
            } else
              c || (f || (f = []), f.push(l, c)), c = k;
          else
            l === "dangerouslySetInnerHTML" ? (k = k ? k.__html : undefined, h = h ? h.__html : undefined, k != null && h !== k && (f = f || []).push(l, k)) : l === "children" ? typeof k !== "string" && typeof k !== "number" || (f = f || []).push(l, "" + k) : l !== "suppressContentEditableWarning" && l !== "suppressHydrationWarning" && (ea.hasOwnProperty(l) ? (k != null && l === "onScroll" && D2("scroll", a), f || h === k || (f = [])) : (f = f || []).push(l, k));
      }
      c && (f = f || []).push("style", c);
      var l = f;
      if (b.updateQueue = l)
        b.flags |= 4;
    }
  };
  Cj = function(a, b, c, d) {
    c !== d && (b.flags |= 4);
  };
  Jj = false;
  U2 = false;
  Kj = typeof WeakSet === "function" ? WeakSet : Set;
  V2 = null;
  Nj = false;
  X2 = null;
  Xj = false;
  lk = Math.ceil;
  mk = ua.ReactCurrentDispatcher;
  nk = ua.ReactCurrentOwner;
  ok = ua.ReactCurrentBatchConfig;
  K2 = 0;
  Q2 = null;
  Y = null;
  Z = 0;
  fj = 0;
  ej = Uf(0);
  T2 = 0;
  pk = null;
  rh = 0;
  qk = 0;
  rk = 0;
  sk = null;
  tk = null;
  fk = 0;
  Gj = Infinity;
  uk = null;
  Oi = false;
  Pi = null;
  Ri = null;
  vk = false;
  wk = null;
  xk = 0;
  yk = 0;
  zk = null;
  Ak = -1;
  Bk = 0;
  Vk = function(a, b, c) {
    if (a !== null)
      if (a.memoizedProps !== b.pendingProps || Wf.current)
        dh = true;
      else {
        if ((a.lanes & c) === 0 && (b.flags & 128) === 0)
          return dh = false, yj(a, b, c);
        dh = (a.flags & 131072) !== 0 ? true : false;
      }
    else
      dh = false, I2 && (b.flags & 1048576) !== 0 && ug(b, ng, b.index);
    b.lanes = 0;
    switch (b.tag) {
      case 2:
        var d = b.type;
        ij(a, b);
        a = b.pendingProps;
        var e = Yf(b, H2.current);
        ch(b, c);
        e = Nh(null, b, d, a, e, c);
        var f = Sh();
        b.flags |= 1;
        typeof e === "object" && e !== null && typeof e.render === "function" && e.$$typeof === undefined ? (b.tag = 1, b.memoizedState = null, b.updateQueue = null, Zf(d) ? (f = true, cg(b)) : f = false, b.memoizedState = e.state !== null && e.state !== undefined ? e.state : null, kh(b), e.updater = Ei, b.stateNode = e, e._reactInternals = b, Ii(b, d, a, c), b = jj(null, b, d, true, f, c)) : (b.tag = 0, I2 && f && vg(b), Xi(null, b, e, c), b = b.child);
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
          throw Error(p2(306, d, ""));
        }
        return b;
      case 0:
        return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), cj(a, b, d, e, c);
      case 1:
        return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), hj(a, b, d, e, c);
      case 3:
        a: {
          kj(b);
          if (a === null)
            throw Error(p2(387));
          d = b.pendingProps;
          f = b.memoizedState;
          e = f.element;
          lh(a, b);
          qh(b, d, null, c);
          var g = b.memoizedState;
          d = g.element;
          if (f.isDehydrated)
            if (f = { element: d, isDehydrated: false, cache: g.cache, pendingSuspenseBoundaries: g.pendingSuspenseBoundaries, transitions: g.transitions }, b.updateQueue.baseState = f, b.memoizedState = f, b.flags & 256) {
              e = Ji(Error(p2(423)), b);
              b = lj(a, b, d, c, e);
              break a;
            } else if (d !== e) {
              e = Ji(Error(p2(424)), b);
              b = lj(a, b, d, c, e);
              break a;
            } else
              for (yg = Lf(b.stateNode.containerInfo.firstChild), xg = b, I2 = true, zg = null, c = Vg(b, null, d, c), b.child = c;c; )
                c.flags = c.flags & -3 | 4096, c = c.sibling;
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
      case 5:
        return Ah(b), a === null && Eg(b), d = b.type, e = b.pendingProps, f = a !== null ? a.memoizedProps : null, g = e.children, Ef(d, e) ? g = null : f !== null && Ef(d, f) && (b.flags |= 32), gj(a, b), Xi(a, b, g, c), b.child;
      case 6:
        return a === null && Eg(b), null;
      case 13:
        return oj(a, b, c);
      case 4:
        return yh(b, b.stateNode.containerInfo), d = b.pendingProps, a === null ? b.child = Ug(b, null, d, c) : Xi(a, b, d, c), b.child;
      case 11:
        return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), Yi(a, b, d, e, c);
      case 7:
        return Xi(a, b, b.pendingProps, c), b.child;
      case 8:
        return Xi(a, b, b.pendingProps.children, c), b.child;
      case 12:
        return Xi(a, b, b.pendingProps.children, c), b.child;
      case 10:
        a: {
          d = b.type._context;
          e = b.pendingProps;
          f = b.memoizedProps;
          g = e.value;
          G2(Wg, d._currentValue);
          d._currentValue = g;
          if (f !== null)
            if (He(f.value, g)) {
              if (f.children === e.children && !Wf.current) {
                b = Zi(a, b, c);
                break a;
              }
            } else
              for (f = b.child, f !== null && (f.return = b);f !== null; ) {
                var h = f.dependencies;
                if (h !== null) {
                  g = f.child;
                  for (var k = h.firstContext;k !== null; ) {
                    if (k.context === d) {
                      if (f.tag === 1) {
                        k = mh(-1, c & -c);
                        k.tag = 2;
                        var l = f.updateQueue;
                        if (l !== null) {
                          l = l.shared;
                          var m = l.pending;
                          m === null ? k.next = k : (k.next = m.next, m.next = k);
                          l.pending = k;
                        }
                      }
                      f.lanes |= c;
                      k = f.alternate;
                      k !== null && (k.lanes |= c);
                      bh(f.return, c, b);
                      h.lanes |= c;
                      break;
                    }
                    k = k.next;
                  }
                } else if (f.tag === 10)
                  g = f.type === b.type ? null : f.child;
                else if (f.tag === 18) {
                  g = f.return;
                  if (g === null)
                    throw Error(p2(341));
                  g.lanes |= c;
                  h = g.alternate;
                  h !== null && (h.lanes |= c);
                  bh(g, c, b);
                  g = f.sibling;
                } else
                  g = f.child;
                if (g !== null)
                  g.return = f;
                else
                  for (g = f;g !== null; ) {
                    if (g === b) {
                      g = null;
                      break;
                    }
                    f = g.sibling;
                    if (f !== null) {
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
      case 9:
        return e = b.type, d = b.pendingProps.children, ch(b, c), e = eh(e), d = d(e), b.flags |= 1, Xi(a, b, d, c), b.child;
      case 14:
        return d = b.type, e = Ci(d, b.pendingProps), e = Ci(d.type, e), $i(a, b, d, e, c);
      case 15:
        return bj(a, b, b.type, b.pendingProps, c);
      case 17:
        return d = b.type, e = b.pendingProps, e = b.elementType === d ? e : Ci(d, e), ij(a, b), b.tag = 1, Zf(d) ? (a = true, cg(b)) : a = false, ch(b, c), Gi(b, d, e), Ii(b, d, e, c), jj(null, b, d, true, a, c);
      case 19:
        return xj(a, b, c);
      case 22:
        return dj(a, b, c);
    }
    throw Error(p2(156, b.tag));
  };
  kl = typeof reportError === "function" ? reportError : function(a) {
    console.error(a);
  };
  ml.prototype.render = ll.prototype.render = function(a) {
    var b = this._internalRoot;
    if (b === null)
      throw Error(p2(409));
    fl(a, b, null, null);
  };
  ml.prototype.unmount = ll.prototype.unmount = function() {
    var a = this._internalRoot;
    if (a !== null) {
      this._internalRoot = null;
      var b = a.containerInfo;
      Rk(function() {
        fl(null, a, null, null);
      });
      b[uf] = null;
    }
  };
  ml.prototype.unstable_scheduleHydration = function(a) {
    if (a) {
      var b = Hc();
      a = { blockedOn: null, target: a, priority: b };
      for (var c = 0;c < Qc.length && b !== 0 && b < Qc[c].priority; c++)
        ;
      Qc.splice(c, 0, a);
      c === 0 && Vc(a);
    }
  };
  Ec = function(a) {
    switch (a.tag) {
      case 3:
        var b = a.stateNode;
        if (b.current.memoizedState.isDehydrated) {
          var c = tc(b.pendingLanes);
          c !== 0 && (Cc(b, c | 1), Dk(b, B2()), (K2 & 6) === 0 && (Gj = B2() + 500, jg()));
        }
        break;
      case 13:
        Rk(function() {
          var b = ih(a, 1);
          if (b !== null) {
            var c = R2();
            gi(b, a, 1, c);
          }
        }), il(a, 1);
    }
  };
  Fc = function(a) {
    if (a.tag === 13) {
      var b = ih(a, 134217728);
      if (b !== null) {
        var c = R2();
        gi(b, a, 134217728, c);
      }
      il(a, 134217728);
    }
  };
  Gc = function(a) {
    if (a.tag === 13) {
      var b = yi(a), c = ih(a, b);
      if (c !== null) {
        var d = R2();
        gi(c, a, b, d);
      }
      il(a, b);
    }
  };
  Hc = function() {
    return C2;
  };
  Ic = function(a, b) {
    var c = C2;
    try {
      return C2 = a, b();
    } finally {
      C2 = c;
    }
  };
  yb = function(a, b, c) {
    switch (b) {
      case "input":
        bb(a, c);
        b = c.name;
        if (c.type === "radio" && b != null) {
          for (c = a;c.parentNode; )
            c = c.parentNode;
          c = c.querySelectorAll("input[name=" + JSON.stringify("" + b) + '][type="radio"]');
          for (b = 0;b < c.length; b++) {
            var d = c[b];
            if (d !== a && d.form === a.form) {
              var e = Db(d);
              if (!e)
                throw Error(p2(90));
              Wa(d);
              bb(d, e);
            }
          }
        }
        break;
      case "textarea":
        ib(a, c);
        break;
      case "select":
        b = c.value, b != null && fb(a, !!c.multiple, b, false);
    }
  };
  Gb = Qk;
  Hb = Rk;
  sl = { usingClientEntryPoint: false, Events: [Cb, ue, Db, Eb, Fb, Qk] };
  tl = { findFiberByHostInstance: Wc, bundleType: 0, version: "18.3.1", rendererPackageName: "react-dom" };
  ul = { bundleType: tl.bundleType, version: tl.version, rendererPackageName: tl.rendererPackageName, rendererConfig: tl.rendererConfig, overrideHookState: null, overrideHookStateDeletePath: null, overrideHookStateRenamePath: null, overrideProps: null, overridePropsDeletePath: null, overridePropsRenamePath: null, setErrorHandler: null, setSuspenseHandler: null, scheduleUpdate: null, currentDispatcherRef: ua.ReactCurrentDispatcher, findHostInstanceByFiber: function(a) {
    a = Zb(a);
    return a === null ? null : a.stateNode;
  }, findFiberByHostInstance: tl.findFiberByHostInstance || jl, findHostInstancesForRefresh: null, scheduleRefresh: null, scheduleRoot: null, setRefreshHandler: null, getCurrentFiber: null, reconcilerVersion: "18.3.1-next-f1338f8080-20240426" };
  if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ !== "undefined") {
    vl = __REACT_DEVTOOLS_GLOBAL_HOOK__;
    if (!vl.isDisabled && vl.supportsFiber)
      try {
        kc = vl.inject(ul), lc = vl;
      } catch (a) {}
  }
  $__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED2 = sl;
  $unstable_batchedUpdates = Qk;
});

// apps/web/node_modules/react-dom/index.js
var require_react_dom = __commonJS(function(exports, module) {
  init_react_dom_production_min();
  function checkDCE() {
    if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ === "undefined" || typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE !== "function") {
      return;
    }
    if (false) {}
    try {
      __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(checkDCE);
    } catch (err) {
      console.error(err);
    }
  }
  if (true) {
    checkDCE();
    module.exports = exports_react_dom_production_min;
  }
});

// apps/web/node_modules/react-dom/client.js
var require_client = __commonJS(function(exports) {
  var m = __toESM(require_react_dom());
  if (true) {
    exports.createRoot = m.createRoot;
    exports.hydrateRoot = m.hydrateRoot;
  }
  var i;
});

// node_modules/.bun/react@18.3.1/node_modules/react/cjs/react-jsx-runtime.production.min.js
var exports_react_jsx_runtime_production_min = {};
__exportCjs(exports_react_jsx_runtime_production_min, {
  Fragment: () => $Fragment2,
  jsx: () => $jsx,
  jsxs: () => $jsxs
}, {
  Fragment: (value3) => $Fragment2 = value3,
  jsx: (value3) => $jsx = value3,
  jsxs: (value3) => $jsxs = value3
});
function q2(c, a, g) {
  var b, d = {}, e = null, h = null;
  g !== undefined && (e = "" + g);
  a.key !== undefined && (e = "" + a.key);
  a.ref !== undefined && (h = a.ref);
  for (b in a)
    m.call(a, b) && !p3.hasOwnProperty(b) && (d[b] = a[b]);
  if (c && c.defaultProps)
    for (b in a = c.defaultProps, a)
      d[b] === undefined && (d[b] = a[b]);
  return { $$typeof: k, type: c, key: e, ref: h, props: d, _owner: n2.current };
}
var f, k, l2, m, n2, p3, $Fragment2, $jsx, $jsxs;
var init_react_jsx_runtime_production_min = __esm(() => {
  f = __toESM(require_react());
  k = Symbol.for("react.element");
  l2 = Symbol.for("react.fragment");
  m = Object.prototype.hasOwnProperty;
  n2 = f.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED.ReactCurrentOwner;
  p3 = { key: true, ref: true, __self: true, __source: true };
  $Fragment2 = l2;
  $jsx = q2;
  $jsxs = q2;
});

// apps/web/node_modules/react/jsx-runtime.js
var require_jsx_runtime = __commonJS(function(exports, module) {
  init_react_jsx_runtime_production_min();
  if (true) {
    module.exports = exports_react_jsx_runtime_production_min;
  }
});

// browser-helper/extension/panel-app.tsx
var import_react17 = __toESM(require_react(), 1);
var import_react_dom = __toESM(require_react_dom(), 1);
var import_client = __toESM(require_client(), 1);

// packages/components/src/store.ts
var import_react = __toESM(require_react(), 1);
function useSnapshotStore(adapter) {
  const subscribe = import_react.useCallback((onStoreChange) => adapter.subscribe(onStoreChange), [adapter]);
  const getSnapshot = import_react.useCallback(() => adapter.getSnapshot(), [adapter]);
  const getServerSnapshot = import_react.useCallback(() => adapter.getServerSnapshot ? adapter.getServerSnapshot() : adapter.getSnapshot(), [adapter]);
  return import_react.useSyncExternalStore(subscribe, getSnapshot, getServerSnapshot);
}
function createMemoryStoreAdapter(initial) {
  let current = initial;
  const listeners = new Set;
  const emit = () => {
    for (const listener of Array.from(listeners)) {
      listener();
    }
  };
  return {
    getSnapshot: () => current,
    getServerSnapshot: () => current,
    subscribe: (listener) => {
      listeners.add(listener);
      let active = true;
      return () => {
        if (!active)
          return;
        active = false;
        listeners.delete(listener);
      };
    },
    setSnapshot: (next) => {
      if (Object.is(current, next))
        return;
      current = next;
      emit();
    },
    updateSnapshot: (updater) => {
      const next = updater(current);
      if (Object.is(current, next))
        return;
      current = next;
      emit();
    },
    listenerCount: () => listeners.size
  };
}
// packages/components/src/StatusBadge.tsx
var jsx_runtime = __toESM(require_jsx_runtime(), 1);
var STATUS_DESCRIPTORS = {
  LocalSaved: { label: "Saved locally", tone: "neutral" },
  PendingSync: { label: "Pending sync", tone: "warning" },
  RemoteConfirmed: { label: "Remote confirmed", tone: "success" },
  Conflict: { label: "Sync conflict", tone: "error" },
  Connecting: { label: "Connecting…", tone: "accent" },
  Connected: { label: "Connected", tone: "success" },
  Reconnecting: { label: "Reconnecting…", tone: "warning" },
  Offline: { label: "Offline", tone: "warning" },
  Disconnected: { label: "Disconnected", tone: "warning" },
  DaemonUnavailable: { label: "Daemon unavailable", tone: "error" },
  Unauthorized: { label: "Unauthorized", tone: "error" },
  Ready: { label: "Search ready", tone: "success" },
  IndexPreparing: { label: "Preparing index…", tone: "accent" },
  IndexCatchingUp: { label: "Index catching up…", tone: "accent" },
  Empty: { label: "Empty", tone: "neutral" },
  Unavailable: { label: "Unavailable", tone: "neutral" },
  Stalled: { label: "Stalled", tone: "warning" },
  Unobserved: { label: "Unobserved", tone: "neutral" }
};
function connectionPhaseToStatus(phase) {
  switch (phase) {
    case "connecting":
      return "Connecting";
    case "connected":
      return "Connected";
    case "reconnecting":
      return "Reconnecting";
    case "offline":
      return "Offline";
    case "daemon_unavailable":
      return "DaemonUnavailable";
    case "unauthorized":
      return "Unauthorized";
    default:
      return "Disconnected";
  }
}
function syncCommitStateToStatus(state) {
  switch (state) {
    case "local_saved":
      return "LocalSaved";
    case "pending_sync":
      return "PendingSync";
    case "remote_confirmed":
      return "RemoteConfirmed";
    case "conflict":
      return "Conflict";
    default:
      return "LocalSaved";
  }
}
function StatusBadge({ status, label, detail, tone, className }) {
  const descriptor = STATUS_DESCRIPTORS[status];
  const resolvedTone = tone ?? descriptor.tone;
  const resolvedLabel = label ?? descriptor.label;
  return /* @__PURE__ */ jsx_runtime.jsxs("span", {
    role: "status",
    className: className ? `trove-badge ${className}` : "trove-badge",
    "data-status": status,
    "data-tone": resolvedTone,
    title: detail ?? resolvedLabel,
    children: [
      /* @__PURE__ */ jsx_runtime.jsx("span", {
        className: "trove-badge-dot",
        "aria-hidden": "true"
      }),
      /* @__PURE__ */ jsx_runtime.jsx("span", {
        children: resolvedLabel
      })
    ]
  });
}
function CapabilityGate({
  allowed,
  reason,
  children,
  fallback,
  renderDisabled,
  className
}) {
  if (allowed) {
    return /* @__PURE__ */ jsx_runtime.jsx(jsx_runtime.Fragment, {
      children
    });
  }
  const resolvedReason = reason?.trim() || "Action unavailable in current context";
  if (renderDisabled) {
    return /* @__PURE__ */ jsx_runtime.jsx(jsx_runtime.Fragment, {
      children: renderDisabled(resolvedReason)
    });
  }
  if (fallback !== undefined) {
    return /* @__PURE__ */ jsx_runtime.jsx(jsx_runtime.Fragment, {
      children: fallback
    });
  }
  return /* @__PURE__ */ jsx_runtime.jsx("div", {
    className: className ? `trove-capability-blocked ${className}` : "trove-capability-blocked",
    "data-capability-blocked": "true",
    "data-disabled-reason": resolvedReason,
    "aria-disabled": "true",
    title: resolvedReason,
    children: /* @__PURE__ */ jsx_runtime.jsx("span", {
      className: "trove-disabled-reason",
      role: "note",
      children: resolvedReason
    })
  });
}
function CapabilityButton({
  allowed,
  disabled = false,
  disabledReason,
  variant = "default",
  showReasonInline = false,
  className,
  title,
  children,
  type = "button",
  onClick,
  ...rest
}) {
  const isDisabled = !allowed || disabled;
  const effectiveReason = !allowed ? disabledReason?.trim() || "Unavailable in current host capability" : disabled ? disabledReason?.trim() || undefined : undefined;
  const variantClass = variant === "primary" ? "trove-btn trove-btn-primary" : variant === "danger" ? "trove-btn trove-btn-danger" : variant === "quiet" ? "trove-btn trove-btn-quiet" : "trove-btn";
  const resolvedClass = className ? `${variantClass} ${className}` : variantClass;
  return /* @__PURE__ */ jsx_runtime.jsxs("span", {
    className: "trove-capability-blocked",
    children: [
      /* @__PURE__ */ jsx_runtime.jsx("button", {
        ...rest,
        type,
        className: resolvedClass,
        disabled: isDisabled,
        "aria-disabled": isDisabled || undefined,
        "data-capability-allowed": String(allowed),
        "data-disabled-reason": effectiveReason,
        title: effectiveReason ?? title,
        onClick: isDisabled ? undefined : onClick,
        children
      }),
      showReasonInline && isDisabled && effectiveReason && /* @__PURE__ */ jsx_runtime.jsx("span", {
        className: "trove-disabled-reason",
        children: effectiveReason
      })
    ]
  });
}
var EMPTY_STATE_COPY = {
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
function EmptyState({
  kind,
  title,
  description,
  errorId,
  action,
  className
}) {
  const defaults = EMPTY_STATE_COPY[kind];
  const isError = kind === "error" || kind === "permission_denied";
  return /* @__PURE__ */ jsx_runtime.jsxs("section", {
    role: isError ? "alert" : "status",
    className: className ? `trove-empty-state ${className}` : "trove-empty-state",
    "data-empty-kind": kind,
    children: [
      defaults.badge && /* @__PURE__ */ jsx_runtime.jsx(StatusBadge, {
        status: defaults.badge
      }),
      /* @__PURE__ */ jsx_runtime.jsx("h3", {
        className: "trove-empty-title",
        children: title ?? defaults.title
      }),
      /* @__PURE__ */ jsx_runtime.jsx("p", {
        className: "trove-empty-description",
        children: description ?? defaults.description
      }),
      errorId && /* @__PURE__ */ jsx_runtime.jsxs("span", {
        className: "trove-error-id",
        children: [
          "Error ID: ",
          errorId
        ]
      }),
      action && /* @__PURE__ */ jsx_runtime.jsx("div", {
        children: action
      })
    ]
  });
}
// packages/components/src/RatingControl.tsx
var import_react2 = __toESM(require_react(), 1);
var jsx_runtime2 = __toESM(require_jsx_runtime(), 1);
function describeRating100(rating100) {
  if (rating100 === null || rating100 === undefined) {
    return {
      kind: "unrated",
      filledStars: 0,
      rawRating100: null,
      label: "Unrated"
    };
  }
  if (rating100 === 0) {
    return {
      kind: "historical_zero",
      filledStars: 0,
      rawRating100: 0,
      label: "Rated 0 (historical)"
    };
  }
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
  const floorStars = Math.floor(clamped / 20);
  return {
    kind: "historical_exact",
    filledStars: floorStars,
    rawRating100: clamped,
    label: `${clamped}/100 (historical)`
  };
}
var STARS = [1, 2, 3, 4, 5];
function RatingControl({
  rating100,
  onRate,
  onClear,
  locked = false,
  disabled = false,
  disabledReason,
  pending = false,
  ariaLabel = "Work rating",
  enableKeyboardShortcuts = true,
  showClearButton = true,
  className
}) {
  const display = describeRating100(rating100);
  const buttonRefs = import_react2.useRef([]);
  const isDisabled = locked || disabled || pending;
  const effectiveReason = locked ? disabledReason?.trim() || "Rating field is locked" : disabled ? disabledReason?.trim() || "Rating unavailable in current context" : pending ? "Rating update in progress" : undefined;
  const focusControlAt = import_react2.useCallback((index) => {
    const total = showClearButton ? 6 : 5;
    const bounded = (index % total + total) % total;
    buttonRefs.current[bounded]?.focus();
  }, [showClearButton]);
  const handleKeyDown = import_react2.useCallback((event) => {
    if (!enableKeyboardShortcuts)
      return;
    if (event.metaKey || event.ctrlKey || event.altKey)
      return;
    if (event.key >= "1" && event.key <= "5") {
      event.preventDefault();
      if (!isDisabled) {
        onRate(Number(event.key));
      }
      return;
    }
    if (event.key === "0" || event.key === "Backspace" || event.key === "Delete") {
      event.preventDefault();
      if (!isDisabled) {
        onClear();
      }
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
  }, [enableKeyboardShortcuts, focusControlAt, isDisabled, onClear, onRate, showClearButton]);
  return /* @__PURE__ */ jsx_runtime2.jsxs("div", {
    role: "group",
    "aria-label": ariaLabel,
    "aria-disabled": isDisabled || undefined,
    className: className ? `trove-rating ${className}` : "trove-rating",
    "data-rating-state": display.kind,
    "data-rating100": display.rawRating100 === null ? "" : String(display.rawRating100),
    "data-locked": locked ? "true" : "false",
    "data-disabled-reason": effectiveReason,
    title: effectiveReason,
    onKeyDown: handleKeyDown,
    children: [
      /* @__PURE__ */ jsx_runtime2.jsx("div", {
        className: "trove-rating-stars",
        children: STARS.map((star, idx) => {
          const filled = star <= display.filledStars;
          const exactStarSelected = display.kind === "stars" && display.filledStars === star;
          return /* @__PURE__ */ jsx_runtime2.jsx("button", {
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
              if (!isDisabled)
                onRate(star);
            },
            children: filled ? "★" : "☆"
          }, star);
        })
      }),
      showClearButton && /* @__PURE__ */ jsx_runtime2.jsx("button", {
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
          if (!isDisabled)
            onClear();
        },
        children: "Clear"
      }),
      /* @__PURE__ */ jsx_runtime2.jsx("span", {
        className: "trove-rating-meta",
        "data-testid": "rating-label",
        children: display.label
      }),
      locked && /* @__PURE__ */ jsx_runtime2.jsx("span", {
        className: "trove-badge",
        "data-tone": "warning",
        "data-testid": "rating-locked-badge",
        children: "Locked"
      }),
      pending && /* @__PURE__ */ jsx_runtime2.jsx("span", {
        className: "trove-badge",
        "data-tone": "accent",
        "data-testid": "rating-pending-badge",
        children: "Saving…"
      }),
      !locked && disabled && effectiveReason && /* @__PURE__ */ jsx_runtime2.jsx("span", {
        className: "trove-disabled-reason",
        "data-testid": "rating-disabled-reason",
        children: effectiveReason
      })
    ]
  });
}
// packages/components/src/ProgressRow.tsx
var import_react3 = __toESM(require_react(), 1);
var jsx_runtime3 = __toESM(require_jsx_runtime(), 1);
var ETA_BLOCKING_REASONS = new Set([
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected"
]);
var RATE_BLOCKING_REASONS = new Set([
  "queued",
  "paused",
  "backoff",
  "reused",
  "disconnected"
]);
var RATE_BLOCKING_ETA_KINDS = new Set([
  "queued",
  "paused",
  "backoff",
  "reused",
  "disconnected",
  "done"
]);
var ETA_BLOCKING_ETA_KINDS = new Set([
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected",
  "done",
  "unknown"
]);
var TERMINAL_STATES = new Set([
  "succeeded",
  "cancelled",
  "failed"
]);
function formatBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes < 0)
    return "0 B";
  if (bytes < 1024)
    return `${Math.round(bytes)} B`;
  if (bytes < 1024 ** 2)
    return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 ** 3)
    return `${(bytes / 1024 ** 2).toFixed(1)} MiB`;
  return `${(bytes / 1024 ** 3).toFixed(2)} GiB`;
}
function formatAmount(value, unit) {
  if (!Number.isFinite(value) || value < 0)
    return "0";
  if (unit === "bytes")
    return formatBytes(value);
  if (unit === "media_ms")
    return formatEtaSeconds(Math.round(value / 1000));
  if (unit === "media_microseconds" || unit === "media_us") {
    return formatEtaSeconds(Math.round(value / 1e6));
  }
  if (unit === "items")
    return `${Math.round(value)} items`;
  return `${Math.round(value)} ${unit}`;
}
function formatRate(ratePerSec, unit) {
  if (ratePerSec === null || ratePerSec === undefined || !Number.isFinite(ratePerSec) || ratePerSec < 0) {
    return null;
  }
  if (unit === "bytes")
    return `${formatBytes(ratePerSec)}/s`;
  if (unit === "items") {
    const formatted = ratePerSec >= 10 ? Math.round(ratePerSec).toString() : ratePerSec.toFixed(1);
    return `${formatted} items/s`;
  }
  if (unit === "media_ms") {
    return `${(ratePerSec / 1000).toFixed(1)}x`;
  }
  if (unit === "media_microseconds" || unit === "media_us") {
    return `${(ratePerSec / 1e6).toFixed(1)}x`;
  }
  return `${ratePerSec.toFixed(1)} ${unit}/s`;
}
function formatEtaSeconds(etaSeconds) {
  if (!Number.isFinite(etaSeconds) || etaSeconds < 0)
    return "—";
  const rounded = Math.ceil(etaSeconds);
  if (rounded < 60)
    return `${rounded}s`;
  const minutes = Math.floor(rounded / 60);
  const seconds = rounded % 60;
  if (minutes < 60) {
    return seconds > 0 ? `${minutes}m ${seconds}s` : `${minutes}m`;
  }
  const hours = Math.floor(minutes / 60);
  const remMinutes = minutes % 60;
  return remMinutes > 0 ? `${hours}h ${remMinutes}m` : `${hours}h`;
}
function formatDisplayPercent(displayPercent, exactPercent, totalKind, state) {
  if (totalKind === "unknown") {
    return { label: null, value: null };
  }
  const raw = displayPercent ?? (exactPercent !== null && exactPercent !== undefined ? Math.floor(exactPercent) : null);
  if (raw === null || !Number.isFinite(raw)) {
    return { label: null, value: null };
  }
  const clamped = state !== undefined && state !== "succeeded" ? Math.max(0, Math.min(99, Math.floor(raw))) : Math.max(0, Math.min(100, Math.floor(raw)));
  const prefix = totalKind === "estimated" ? "~" : "";
  return { label: `${prefix}${clamped}%`, value: clamped };
}
function waitingBadgeInfo(reason, isStale, state) {
  if (isStale)
    return { label: "Observation stale", tone: "warning" };
  if (reason === "disconnected")
    return { label: "Disconnected", tone: "warning" };
  if (reason === "stalled")
    return { label: "Stalled", tone: "warning" };
  if (reason === "paused" || state === "paused")
    return { label: "Paused", tone: "warning" };
  if (reason === "backoff")
    return { label: "Backoff", tone: "warning" };
  if (reason === "queued")
    return { label: "Queued", tone: "neutral" };
  if (reason === "reused")
    return { label: "Reused", tone: "neutral" };
  if (state === "failed")
    return { label: "Failed", tone: "error" };
  if (state === "cancelled")
    return { label: "Cancelled", tone: "neutral" };
  if (state === "succeeded")
    return { label: "Succeeded", tone: "success" };
  if (state === "unobserved")
    return { label: "Unobserved", tone: "neutral" };
  return null;
}
function resolveEtaDisplay(etaSeconds, etaBasis, waitingReason, isStale, state, etaKind) {
  if (isStale)
    return null;
  if (state && (TERMINAL_STATES.has(state) || state === "unobserved"))
    return null;
  if (ETA_BLOCKING_REASONS.has(waitingReason))
    return null;
  if (etaKind && ETA_BLOCKING_ETA_KINDS.has(etaKind))
    return null;
  if (waitingReason === "estimating" || etaKind === "estimating")
    return "Estimating…";
  if (etaSeconds === null || etaSeconds === undefined || !Number.isFinite(etaSeconds)) {
    return null;
  }
  const formatted = formatEtaSeconds(etaSeconds);
  if (etaBasis && etaBasis !== "overall" && etaBasis !== "job" && etaBasis !== "overall_bytes" && etaBasis !== "target_bytes") {
    return `${etaBasis}: ~${formatted}`;
  }
  return `ETA ~${formatted}`;
}
function isTargetRowTerminal(target) {
  if (target.status && TERMINAL_STATES.has(target.status))
    return true;
  if (target.failureLabel)
    return true;
  const phase = target.phase.trim().toLowerCase();
  return phase === "done" || phase === "completed" || phase === "succeeded" || phase === "failed" || phase === "cancelled" || phase === "canceled" || phase === "skipped" || phase === "quarantined" || phase === "unchanged";
}
function TargetRow({
  target,
  parentStale
}) {
  const terminal = isTargetRowTerminal(target);
  const unobserved = !terminal && (target.status === "unobserved" || Boolean(target.awaitingDurableReconcile));
  const effectiveStale = !terminal && (parentStale || Boolean(target.isStale));
  const pct = formatDisplayPercent(undefined, target.percent, target.totalKind);
  const rateBlocked = terminal || unobserved || effectiveStale || RATE_BLOCKING_REASONS.has(target.waitingReason) || Boolean(target.etaKind && RATE_BLOCKING_ETA_KINDS.has(target.etaKind));
  const rate = !rateBlocked ? formatRate(target.ratePerSec, target.unit) : null;
  const eta = resolveEtaDisplay(target.etaSeconds, target.etaBasis, target.waitingReason, effectiveStale, terminal ? target.status ?? "succeeded" : unobserved ? "unobserved" : target.status, target.etaKind);
  const totalText = target.total !== null && target.total !== undefined ? `${target.totalKind === "estimated" ? "~" : ""}${formatAmount(target.total, target.unit)}` : null;
  return /* @__PURE__ */ jsx_runtime3.jsxs("div", {
    className: "trove-progress-target",
    "data-testid": "progress-target-row",
    "data-target-key": target.targetKey,
    "data-target-status": target.status ?? (terminal ? "succeeded" : undefined),
    "data-awaiting-reconcile": target.awaitingDurableReconcile ? "true" : "false",
    "data-waiting-reason": target.waitingReason,
    "data-stale": effectiveStale ? "true" : "false",
    children: [
      /* @__PURE__ */ jsx_runtime3.jsxs("div", {
        className: "trove-progress-target-head",
        children: [
          /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            children: [
              /* @__PURE__ */ jsx_runtime3.jsx("strong", {
                children: target.name
              }),
              target.mediaKind ? ` · ${target.mediaKind}` : ""
            ]
          }),
          /* @__PURE__ */ jsx_runtime3.jsx("span", {
            className: "trove-badge",
            "data-tone": target.failureLabel ? "error" : terminal && !target.excluded ? "success" : "neutral",
            children: target.phase
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime3.jsxs("div", {
        className: "trove-progress-metrics",
        children: [
          /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            children: [
              formatAmount(target.completed, target.unit),
              totalText ? ` / ${totalText}` : "",
              pct.label ? ` (${pct.label})` : ""
            ]
          }),
          rate && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            "data-testid": "target-rate",
            children: rate
          }),
          eta && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            "data-testid": "target-eta",
            children: eta
          }),
          effectiveStale && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            className: "trove-badge",
            "data-tone": "warning",
            children: "Stale"
          }),
          !effectiveStale && unobserved && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            className: "trove-badge",
            "data-testid": "target-status-badge",
            "data-tone": "neutral",
            children: "Unobserved"
          }),
          !effectiveStale && !unobserved && target.waitingReason !== "none" && target.waitingReason !== "estimating" && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            className: "trove-badge",
            "data-testid": "target-waiting-badge",
            "data-tone": "warning",
            children: target.waitingReason
          }),
          target.bytesRetried !== undefined && target.bytesRetried > 0 && /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            "data-testid": "target-retried",
            children: [
              "Retried ",
              formatBytes(target.bytesRetried)
            ]
          }),
          target.failureLabel && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            className: "trove-badge",
            "data-tone": "error",
            role: "alert",
            children: target.failureLabel
          })
        ]
      }),
      target.stageMeters && target.stageMeters.length > 0 && /* @__PURE__ */ jsx_runtime3.jsx("div", {
        className: "trove-progress-stages",
        "data-testid": "target-stage-meters",
        children: target.stageMeters.map((meter) => {
          const meterRateBlocked = terminal || unobserved || effectiveStale || RATE_BLOCKING_REASONS.has(meter.waitingReason) || Boolean(meter.etaKind && RATE_BLOCKING_ETA_KINDS.has(meter.etaKind));
          const meterRate = !meterRateBlocked ? formatRate(meter.ratePerSec, meter.unit) : null;
          const meterEta = resolveEtaDisplay(meter.etaSeconds, meter.etaBasis, meter.waitingReason, effectiveStale, terminal ? target.status ?? "succeeded" : unobserved ? "unobserved" : target.status, meter.etaKind);
          const meterTotalText = meter.total != null ? `${meter.totalKind === "estimated" ? "~" : ""}${formatAmount(meter.total, meter.unit)}` : null;
          return /* @__PURE__ */ jsx_runtime3.jsxs("span", {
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
              meter.bytesRetried !== undefined && meter.bytesRetried > 0 ? ` · Retried ${formatBytes(meter.bytesRetried)}` : ""
            ]
          }, `${meter.phase}-${meter.unit}-${meter.stageInstance ?? 0}`);
        })
      })
    ]
  });
}
function formatOriginLabel(origin) {
  if (origin === "capture")
    return "Capture";
  if (origin === "subscription")
    return "Subscription";
  if (origin === "source")
    return "Import";
  return null;
}
function formatShortProvider(providerId) {
  if (!providerId)
    return null;
  const trimmed = providerId.trim();
  if (!trimmed || trimmed === "unknown")
    return null;
  return trimmed.startsWith("trove.") ? trimmed.slice("trove.".length) : trimmed;
}
function ProgressRow({
  snapshot,
  expanded,
  defaultExpanded = false,
  onToggleExpand,
  onLoadMoreTargets,
  onPause,
  onResume,
  onCancel,
  onRetry,
  onViewBatch,
  compact = false,
  className
}) {
  const [internalExpanded, setInternalExpanded] = import_react3.useState(defaultExpanded);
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
  const totalText = snapshot.total !== null && snapshot.total !== undefined ? `${snapshot.totalKind === "estimated" ? "~" : ""}${formatAmount(snapshot.total, unit)}` : null;
  const toggleExpand = () => {
    const next = !isExpanded;
    if (expanded === undefined) {
      setInternalExpanded(next);
    }
    onToggleExpand?.(next);
  };
  const caps = snapshot.capabilities;
  const isIndeterminate = snapshot.totalKind === "unknown" && !TERMINAL_STATES.has(snapshot.state) && snapshot.state !== "unobserved" && snapshot.state !== "paused" && !snapshot.isStale && snapshot.waitingReason !== "disconnected";
  const targetsRegionId = `trove-targets-${snapshot.id}`;
  const originLabel = formatOriginLabel(snapshot.origin);
  const shortProvider = formatShortProvider(snapshot.providerId);
  const showProviderBadge = shortProvider !== null && !snapshot.name.toLowerCase().startsWith(shortProvider.toLowerCase()) && !(snapshot.providerId && snapshot.name.startsWith(snapshot.providerId));
  return /* @__PURE__ */ jsx_runtime3.jsxs("article", {
    className: className ? `trove-progress-row ${className}` : "trove-progress-row",
    "data-testid": "progress-row",
    "data-job-id": snapshot.id,
    "data-state": snapshot.state,
    "data-stale": snapshot.isStale ? "true" : "false",
    "data-waiting-reason": snapshot.waitingReason,
    children: [
      /* @__PURE__ */ jsx_runtime3.jsxs("div", {
        className: "trove-progress-header",
        children: [
          /* @__PURE__ */ jsx_runtime3.jsxs("div", {
            className: "trove-progress-title-group",
            children: [
              hasTargetsSection && /* @__PURE__ */ jsx_runtime3.jsx("button", {
                type: "button",
                className: "trove-btn trove-btn-quiet",
                "aria-expanded": isExpanded,
                "aria-controls": targetsRegionId,
                "aria-label": isExpanded ? `Collapse targets for ${snapshot.name}` : `Expand targets for ${snapshot.name}`,
                "data-testid": "progress-expand-toggle",
                onClick: toggleExpand,
                children: isExpanded ? "▾" : "▸"
              }),
              /* @__PURE__ */ jsx_runtime3.jsx("span", {
                className: "trove-progress-title",
                title: snapshot.name,
                children: snapshot.name
              }),
              originLabel && /* @__PURE__ */ jsx_runtime3.jsx("span", {
                className: "trove-badge",
                "data-testid": "progress-origin-badge",
                "data-origin": snapshot.origin ?? undefined,
                "data-tone": "neutral",
                children: originLabel
              }),
              showProviderBadge && /* @__PURE__ */ jsx_runtime3.jsx("span", {
                className: "trove-badge",
                "data-testid": "progress-provider-badge",
                "data-tone": "neutral",
                children: shortProvider
              }),
              /* @__PURE__ */ jsx_runtime3.jsx("span", {
                className: "trove-badge",
                "data-testid": "progress-stage-badge",
                "data-tone": "accent",
                children: snapshot.phase
              }),
              badge && /* @__PURE__ */ jsx_runtime3.jsx("span", {
                className: "trove-badge",
                "data-testid": "progress-status-badge",
                "data-tone": badge.tone,
                children: badge.label
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime3.jsxs("div", {
            className: "trove-progress-actions",
            children: [
              onPause && /* @__PURE__ */ jsx_runtime3.jsx(CapabilityButton, {
                allowed: caps?.canPause ?? false,
                disabledReason: caps?.disabledReasons?.pause ?? "Pause unavailable for this job",
                onClick: onPause,
                "data-testid": "progress-action-pause",
                children: "Pause"
              }),
              onResume && /* @__PURE__ */ jsx_runtime3.jsx(CapabilityButton, {
                allowed: caps?.canResume ?? false,
                disabledReason: caps?.disabledReasons?.resume ?? "Resume unavailable for this job",
                onClick: onResume,
                "data-testid": "progress-action-resume",
                children: "Resume"
              }),
              onRetry && /* @__PURE__ */ jsx_runtime3.jsx(CapabilityButton, {
                allowed: caps?.canRetry ?? false,
                disabledReason: caps?.disabledReasons?.retry ?? "Retry unavailable for this job",
                onClick: onRetry,
                "data-testid": "progress-action-retry",
                children: "Retry"
              }),
              onCancel && /* @__PURE__ */ jsx_runtime3.jsx(CapabilityButton, {
                allowed: caps?.canCancel ?? false,
                disabledReason: caps?.disabledReasons?.cancel ?? "Cancel unavailable for this job",
                variant: "danger",
                onClick: onCancel,
                "data-testid": "progress-action-cancel",
                children: "Cancel"
              }),
              onViewBatch && /* @__PURE__ */ jsx_runtime3.jsx(CapabilityButton, {
                allowed: caps?.canViewBatch ?? true,
                disabledReason: caps?.disabledReasons?.viewBatch ?? "Batch results unavailable",
                variant: "primary",
                onClick: onViewBatch,
                "data-testid": "progress-action-view-batch",
                children: "View batch"
              })
            ]
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime3.jsx("div", {
        className: "trove-progress-track",
        role: "progressbar",
        "aria-label": `${snapshot.name} progress`,
        "aria-valuemin": 0,
        "aria-valuemax": 100,
        "aria-valuenow": pct.value ?? undefined,
        children: /* @__PURE__ */ jsx_runtime3.jsx("div", {
          className: "trove-progress-fill",
          "data-indeterminate": isIndeterminate ? "true" : "false",
          style: pct.value !== null ? { width: `${pct.value}%` } : undefined
        })
      }),
      /* @__PURE__ */ jsx_runtime3.jsxs("div", {
        className: "trove-progress-metrics",
        children: [
          /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            "data-testid": "progress-amount",
            children: [
              formatAmount(snapshot.completed, unit),
              totalText ? ` / ${totalText}` : ""
            ]
          }),
          pct.label && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            "data-testid": "progress-percent",
            children: pct.label
          }),
          primaryRate && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            "data-testid": "progress-rate",
            children: primaryRate
          }),
          secondaryItemsRate && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            "data-testid": "progress-items-rate",
            children: secondaryItemsRate
          }),
          etaLabel && /* @__PURE__ */ jsx_runtime3.jsx("span", {
            "data-testid": "progress-eta",
            children: etaLabel
          }),
          snapshot.targetsKnown !== undefined && /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            "data-testid": "progress-targets-count",
            children: [
              snapshot.targetsDone ?? 0,
              " / ",
              snapshot.targetsKnown,
              snapshot.targetsFinal === false ? "+" : "",
              " targets"
            ]
          }),
          snapshot.bytesRetried !== undefined && snapshot.bytesRetried > 0 && /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            "data-testid": "progress-retried",
            children: [
              "Retried ",
              formatBytes(snapshot.bytesRetried)
            ]
          }),
          snapshot.errorId && /* @__PURE__ */ jsx_runtime3.jsxs("span", {
            className: "trove-error-id",
            children: [
              "Error ID: ",
              snapshot.errorId
            ]
          })
        ]
      }),
      snapshot.stageMeters && snapshot.stageMeters.length > 0 && /* @__PURE__ */ jsx_runtime3.jsx("div", {
        className: "trove-progress-stages",
        "data-testid": "progress-stage-meters",
        "data-compact": compact ? "true" : "false",
        children: snapshot.stageMeters.map((meter) => {
          const mRateStopped = rateStopped || RATE_BLOCKING_REASONS.has(meter.waitingReason) || Boolean(meter.etaKind && RATE_BLOCKING_ETA_KINDS.has(meter.etaKind));
          const mRate = !mRateStopped ? formatRate(meter.ratePerSec, meter.unit) : null;
          const mEta = resolveEtaDisplay(meter.etaSeconds, meter.etaBasis, meter.waitingReason, snapshot.isStale, snapshot.state, meter.etaKind);
          const mTotalText = meter.total != null ? `${meter.totalKind === "estimated" ? "~" : ""}${formatAmount(meter.total, meter.unit)}` : null;
          return /* @__PURE__ */ jsx_runtime3.jsxs("span", {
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
              meter.bytesRetried !== undefined && meter.bytesRetried > 0 ? ` · Retried ${formatBytes(meter.bytesRetried)}` : ""
            ]
          }, `${meter.phase}-${meter.unit}-${meter.stageInstance ?? 0}`);
        })
      }),
      isExpanded && hasTargetsSection && /* @__PURE__ */ jsx_runtime3.jsxs("div", {
        id: targetsRegionId,
        className: "trove-progress-targets",
        "data-testid": "progress-targets",
        children: [
          targets.map((target) => /* @__PURE__ */ jsx_runtime3.jsx(TargetRow, {
            target,
            parentStale: snapshot.isStale
          }, target.targetKey)),
          snapshot.hasMoreTargets && onLoadMoreTargets && /* @__PURE__ */ jsx_runtime3.jsx("button", {
            type: "button",
            className: "trove-btn",
            "data-testid": "progress-load-more-targets",
            onClick: onLoadMoreTargets,
            children: "Load more targets"
          })
        ]
      })
    ]
  });
}
// packages/components/src/LayoutPrimitives.tsx
var import_react4 = __toESM(require_react(), 1);
var jsx_runtime4 = __toESM(require_jsx_runtime(), 1);
function isEditableEventTarget(target) {
  if (!target || typeof target !== "object")
    return false;
  const el = target;
  const tag = el.tagName?.toUpperCase();
  if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT")
    return true;
  if (el.isContentEditable)
    return true;
  if (el.getAttribute?.("contenteditable") === "true")
    return true;
  return false;
}
function VirtualListHeader({
  columns,
  sortField,
  sortDirection,
  onSort,
  onResizeColumn,
  onResizeCommit,
  onReorderColumn,
  dragThresholdPx = 4,
  className
}) {
  const suppressNextClickRef = import_react4.useRef(false);
  const reorderOriginRef = import_react4.useRef(null);
  const resizeOriginRef = import_react4.useRef(null);
  const [draggingIndex, setDraggingIndex] = import_react4.useState(null);
  const handleSortClick = (column) => {
    if (suppressNextClickRef.current) {
      suppressNextClickRef.current = false;
      return;
    }
    if (!column.sortable)
      return;
    onSort?.(column.fieldKey);
  };
  const handleCellPointerDown = (index, event) => {
    reorderOriginRef.current = { index, startX: event.clientX, moved: false };
  };
  const handleCellPointerMove = (event) => {
    const origin = reorderOriginRef.current;
    if (!origin)
      return;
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
    if (!origin || !origin.moved)
      return;
    suppressNextClickRef.current = true;
    if (origin.index !== targetIndex) {
      onReorderColumn?.(origin.index, targetIndex);
    }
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
    if (!origin)
      return;
    event.stopPropagation();
    const nextWidth = Math.max(origin.minWidth, Math.round(origin.startWidth + (event.clientX - origin.startX)));
    if (nextWidth !== origin.lastWidth) {
      origin.lastWidth = nextWidth;
      onResizeColumn?.(origin.fieldKey, nextWidth);
    }
  };
  const handleResizePointerUp = (event) => {
    const origin = resizeOriginRef.current;
    if (!origin)
      return;
    event.stopPropagation();
    resizeOriginRef.current = null;
    suppressNextClickRef.current = true;
    onResizeCommit?.(origin.fieldKey, origin.lastWidth);
  };
  return /* @__PURE__ */ jsx_runtime4.jsx("div", {
    role: "row",
    className: className ? `trove-list-header ${className}` : "trove-list-header",
    "data-testid": "virtual-list-header",
    children: columns.map((column, index) => {
      const isSorted = sortField === column.fieldKey;
      const ariaSort = isSorted ? sortDirection === "asc" ? "ascending" : "descending" : "none";
      return /* @__PURE__ */ jsx_runtime4.jsxs("div", {
        role: "columnheader",
        "aria-sort": column.sortable ? ariaSort : undefined,
        className: "trove-list-header-cell",
        "data-column-key": column.fieldKey,
        "data-dragging": draggingIndex === index ? "true" : "false",
        style: { width: `${column.width}px`, minWidth: `${column.minWidth}px` },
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
          if (onReorderColumn)
            e.preventDefault();
        },
        onDrop: (e) => {
          e.preventDefault();
          const raw = e.dataTransfer?.getData("text/plain");
          const from = raw !== undefined && raw !== "" ? Number(raw) : draggingIndex;
          setDraggingIndex(null);
          suppressNextClickRef.current = true;
          if (from !== null && Number.isInteger(from) && from !== index) {
            onReorderColumn?.(from, index);
          }
        },
        onDragEnd: () => {
          setDraggingIndex(null);
        },
        children: [
          /* @__PURE__ */ jsx_runtime4.jsxs("button", {
            type: "button",
            className: "trove-list-header-button",
            disabled: !column.sortable,
            "data-sort-button": column.fieldKey,
            onClick: () => handleSortClick(column),
            children: [
              /* @__PURE__ */ jsx_runtime4.jsx("span", {
                children: column.label
              }),
              isSorted && /* @__PURE__ */ jsx_runtime4.jsx("span", {
                "aria-hidden": "true",
                children: sortDirection === "asc" ? "↑" : "↓"
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime4.jsx("div", {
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
          })
        ]
      }, column.fieldKey);
    })
  });
}
// packages/components/src/VirtualizedList.tsx
var import_react5 = __toESM(require_react(), 1);
var jsx_runtime5 = __toESM(require_jsx_runtime(), 1);
var DEFAULT_ROW_HEIGHT = 40;
var DEFAULT_SECTION_HEADER_HEIGHT = 28;
var DEFAULT_OVERSCAN = 6;
var DEFAULT_ESTIMATED_VIEWPORT_HEIGHT = 480;
function sanitizeHeight(value, fallback) {
  return Number.isFinite(value) && value > 0 ? value : fallback;
}
function buildVirtualListLayout({
  itemCount,
  rowHeight,
  getItemHeightAt,
  sections,
  sectionHeaderHeight = DEFAULT_SECTION_HEADER_HEIGHT
}) {
  const safeRowHeight = sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT);
  const safeSectionHeight = sanitizeHeight(sectionHeaderHeight, DEFAULT_SECTION_HEADER_HEIGHT);
  const safeCount = Math.max(0, Math.trunc(itemCount));
  const entries = [];
  const itemOffsets = new Array(safeCount);
  const itemHeights = new Array(safeCount);
  let sectionsByStart = null;
  const trailingSections = [];
  if (sections && sections.length > 0) {
    sectionsByStart = new Map;
    for (let s = 0;s < sections.length; s += 1) {
      const section = sections[s];
      const clampedStart = Math.max(0, Math.trunc(section.startIndex));
      if (clampedStart >= safeCount) {
        trailingSections.push({ section, sectionIndex: s });
      } else {
        const bucket = sectionsByStart.get(clampedStart);
        if (bucket) {
          bucket.push({ section, sectionIndex: s });
        } else {
          sectionsByStart.set(clampedStart, [{ section, sectionIndex: s }]);
        }
      }
    }
  }
  let cursorY = 0;
  for (let i = 0;i < safeCount; i += 1) {
    const headerBucket = sectionsByStart?.get(i);
    if (headerBucket) {
      for (const { section, sectionIndex } of headerBucket) {
        entries.push({
          kind: "section",
          entryIndex: entries.length,
          section,
          sectionIndex,
          top: cursorY,
          height: safeSectionHeight
        });
        cursorY += safeSectionHeight;
      }
    }
    const h = getItemHeightAt ? sanitizeHeight(getItemHeightAt(i), safeRowHeight) : safeRowHeight;
    itemOffsets[i] = cursorY;
    itemHeights[i] = h;
    entries.push({
      kind: "item",
      entryIndex: entries.length,
      itemIndex: i,
      top: cursorY,
      height: h
    });
    cursorY += h;
  }
  for (const { section, sectionIndex } of trailingSections) {
    entries.push({
      kind: "section",
      entryIndex: entries.length,
      section,
      sectionIndex,
      top: cursorY,
      height: safeSectionHeight
    });
    cursorY += safeSectionHeight;
  }
  return {
    entries,
    itemOffsets,
    itemHeights,
    totalHeight: cursorY
  };
}
function findFirstEntryAfter(entries, offset) {
  let lo = 0;
  let hi = entries.length;
  while (lo < hi) {
    const mid = lo + hi >>> 1;
    const entry = entries[mid];
    if (entry.top + entry.height <= offset) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}
function findFirstEntryAtOrAfter(entries, offset) {
  let lo = 0;
  let hi = entries.length;
  while (lo < hi) {
    const mid = lo + hi >>> 1;
    const entry = entries[mid];
    if (entry.top < offset) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}
function computeVirtualRange(options) {
  const overscan = Math.max(0, Math.trunc(options.overscan ?? DEFAULT_OVERSCAN));
  const layout = options.layout ?? buildVirtualListLayout({
    itemCount: options.itemCount ?? 0,
    rowHeight: options.rowHeight ?? DEFAULT_ROW_HEIGHT,
    ...options.getItemHeightAt ? { getItemHeightAt: options.getItemHeightAt } : {},
    ...options.sections ? { sections: options.sections } : {},
    ...options.sectionHeaderHeight !== undefined ? { sectionHeaderHeight: options.sectionHeaderHeight } : {}
  });
  const { entries, totalHeight } = layout;
  if (entries.length === 0) {
    return {
      startEntryIndex: 0,
      endEntryIndex: 0,
      visibleStartEntryIndex: 0,
      visibleEndEntryIndex: 0,
      startIndex: 0,
      endIndex: 0,
      visibleStartIndex: -1,
      visibleEndIndex: 0,
      firstVisibleItemIndex: null,
      firstVisiblePixelOffset: 0,
      totalHeight: 0
    };
  }
  const effectiveScrollTop = Math.max(0, Number.isFinite(options.scrollTop) ? options.scrollTop : 0);
  const effectiveViewportHeight = Math.max(0, Number.isFinite(options.viewportHeight) ? options.viewportHeight : 0);
  const viewportBottom = effectiveScrollTop + effectiveViewportHeight;
  const visibleStartEntryIndex = Math.min(entries.length, findFirstEntryAfter(entries, effectiveScrollTop));
  const visibleEndEntryIndex = effectiveViewportHeight <= 0 ? visibleStartEntryIndex : Math.max(visibleStartEntryIndex, Math.min(entries.length, findFirstEntryAtOrAfter(entries, viewportBottom)));
  const startEntryIndex = Math.max(0, visibleStartEntryIndex - overscan);
  const endEntryIndex = Math.min(entries.length, visibleEndEntryIndex + overscan);
  let startIndex = -1;
  let endIndex = 0;
  for (let i = startEntryIndex;i < endEntryIndex; i += 1) {
    const entry = entries[i];
    if (entry.kind === "item") {
      if (startIndex === -1)
        startIndex = entry.itemIndex;
      endIndex = entry.itemIndex + 1;
    }
  }
  if (startIndex === -1) {
    startIndex = 0;
    endIndex = 0;
  }
  let visibleStartIndex = -1;
  let visibleEndIndex = 0;
  let firstVisibleItemEntry = null;
  for (let i = visibleStartEntryIndex;i < visibleEndEntryIndex; i += 1) {
    const entry = entries[i];
    if (entry.kind === "item") {
      if (visibleStartIndex === -1) {
        visibleStartIndex = entry.itemIndex;
        firstVisibleItemEntry = entry;
      }
      visibleEndIndex = entry.itemIndex + 1;
    }
  }
  if (firstVisibleItemEntry === null && visibleStartEntryIndex < entries.length) {
    for (let i = visibleStartEntryIndex;i < endEntryIndex; i += 1) {
      const entry = entries[i];
      if (entry.kind === "item") {
        firstVisibleItemEntry = entry;
        break;
      }
    }
  }
  const firstVisibleItemIndex = firstVisibleItemEntry ? firstVisibleItemEntry.itemIndex : null;
  const firstVisiblePixelOffset = firstVisibleItemEntry ? effectiveScrollTop - firstVisibleItemEntry.top : 0;
  return {
    startEntryIndex,
    endEntryIndex,
    visibleStartEntryIndex,
    visibleEndEntryIndex,
    startIndex,
    endIndex,
    visibleStartIndex,
    visibleEndIndex,
    firstVisibleItemIndex,
    firstVisiblePixelOffset,
    totalHeight
  };
}
function computeWindowShiftCompensation({
  prevGeneration,
  nextGeneration,
  prevKeys,
  nextKeys,
  prevItemOffsets,
  nextItemOffsets,
  anchorKey,
  fallbackAnchorKeys,
  currentScrollTop
}) {
  const safeScrollTop = Math.max(0, Number.isFinite(currentScrollTop) ? currentScrollTop : 0);
  const noop = {
    adjusted: false,
    anchorKey: null,
    prevOffset: null,
    nextOffset: null,
    deltaPx: 0,
    nextScrollTop: safeScrollTop
  };
  if (prevGeneration !== undefined && nextGeneration !== undefined && prevGeneration !== nextGeneration) {
    return noop;
  }
  if (prevKeys.length === 0 || nextKeys.length === 0) {
    return noop;
  }
  const prevFirst = prevKeys[0];
  const nextFirst = nextKeys[0];
  if (prevFirst === nextFirst && safeScrollTop === 0) {
    return noop;
  }
  const candidates = [];
  if (anchorKey)
    candidates.push(anchorKey);
  if (fallbackAnchorKeys) {
    for (const key of fallbackAnchorKeys) {
      if (key && !candidates.includes(key)) {
        candidates.push(key);
      }
    }
  }
  if (candidates.length === 0) {
    return noop;
  }
  const prevIndexByKey = new Map;
  for (let i = 0;i < prevKeys.length; i += 1) {
    prevIndexByKey.set(prevKeys[i], i);
  }
  const nextIndexByKey = new Map;
  for (let i = 0;i < nextKeys.length; i += 1) {
    nextIndexByKey.set(nextKeys[i], i);
  }
  for (const candidate of candidates) {
    const prevIdx = prevIndexByKey.get(candidate);
    const nextIdx = nextIndexByKey.get(candidate);
    if (prevIdx === undefined || nextIdx === undefined)
      continue;
    const prevOffset = prevItemOffsets[prevIdx];
    const nextOffset = nextItemOffsets[nextIdx];
    if (prevOffset === undefined || nextOffset === undefined)
      continue;
    const deltaPx = nextOffset - prevOffset;
    if (deltaPx === 0) {
      return {
        adjusted: false,
        anchorKey: candidate,
        prevOffset,
        nextOffset,
        deltaPx: 0,
        nextScrollTop: safeScrollTop
      };
    }
    const nextScrollTop = Math.max(0, safeScrollTop + deltaPx);
    return {
      adjusted: true,
      anchorKey: candidate,
      prevOffset,
      nextOffset,
      deltaPx,
      nextScrollTop
    };
  }
  return noop;
}
function areViewportChangesEqual(prev, next) {
  if (!prev)
    return false;
  if (prev.firstVisibleKey !== next.firstVisibleKey)
    return false;
  if (Math.round(prev.pixelOffset) !== Math.round(next.pixelOffset))
    return false;
  if (prev.visibleKeys.length !== next.visibleKeys.length)
    return false;
  for (let i = 0;i < prev.visibleKeys.length; i += 1) {
    if (prev.visibleKeys[i] !== next.visibleKeys[i])
      return false;
  }
  return true;
}
function VirtualizedList({
  items,
  getItemKey,
  renderItem,
  rowHeight = DEFAULT_ROW_HEIGHT,
  getItemHeight,
  sections,
  sectionHeaderHeight = DEFAULT_SECTION_HEADER_HEIGHT,
  renderSectionHeader,
  overscan = DEFAULT_OVERSCAN,
  estimatedViewportHeight = DEFAULT_ESTIMATED_VIEWPORT_HEIGHT,
  generation = 0,
  hasNext = true,
  hasPrevious = true,
  loading = false,
  reachEndThresholdPx,
  reachStartThresholdPx,
  onReachEnd,
  onReachStart,
  onViewportChange,
  restoreAnchor,
  selectedKey,
  onSelectKey,
  onActivateKey,
  onKeyShortcut,
  stickyHeader,
  stickyHeaderHeight,
  ariaLabel = "Virtualized list",
  className
}) {
  const scrollContainerRef = import_react5.useRef(null);
  const stickyHeaderRef = import_react5.useRef(null);
  const [scrollTop, setScrollTop] = import_react5.useState(0);
  const [viewportHeight, setViewportHeight] = import_react5.useState(() => sanitizeHeight(estimatedViewportHeight, DEFAULT_ESTIMATED_VIEWPORT_HEIGHT));
  const [measuredStickyHeight, setMeasuredStickyHeight] = import_react5.useState(0);
  const effectiveStickyHeight = stickyHeader ? stickyHeaderHeight !== undefined && Number.isFinite(stickyHeaderHeight) ? Math.max(0, stickyHeaderHeight) : measuredStickyHeight : 0;
  const effectiveViewportHeight = Math.max(0, viewportHeight - effectiveStickyHeight);
  const scrollTopRef = import_react5.useRef(0);
  const viewportHeightRef = import_react5.useRef(viewportHeight);
  viewportHeightRef.current = viewportHeight;
  const effectiveViewportHeightRef = import_react5.useRef(effectiveViewportHeight);
  effectiveViewportHeightRef.current = effectiveViewportHeight;
  const itemKeys = import_react5.useMemo(() => items.map((item, idx) => getItemKey(item, idx)), [getItemKey, items]);
  const keyToIndex = import_react5.useMemo(() => {
    const map = new Map;
    for (let i = 0;i < itemKeys.length; i += 1) {
      map.set(itemKeys[i], i);
    }
    return map;
  }, [itemKeys]);
  const layout = import_react5.useMemo(() => buildVirtualListLayout({
    itemCount: items.length,
    rowHeight,
    ...getItemHeight ? {
      getItemHeightAt: (idx) => {
        const item = items[idx];
        return item !== undefined ? getItemHeight(item, idx) : rowHeight;
      }
    } : {},
    ...sections ? { sections } : {},
    sectionHeaderHeight
  }), [getItemHeight, items, rowHeight, sectionHeaderHeight, sections]);
  const range = import_react5.useMemo(() => computeVirtualRange({
    layout,
    scrollTop,
    viewportHeight: effectiveViewportHeight,
    overscan
  }), [effectiveViewportHeight, layout, overscan, scrollTop]);
  const currentFirstVisibleKey = range.firstVisibleItemIndex !== null ? itemKeys[range.firstVisibleItemIndex] ?? null : null;
  const currentVisibleKeys = import_react5.useMemo(() => {
    if (range.visibleStartIndex < 0 || range.visibleEndIndex <= range.visibleStartIndex) {
      return [];
    }
    return itemKeys.slice(range.visibleStartIndex, range.visibleEndIndex);
  }, [itemKeys, range.visibleEndIndex, range.visibleStartIndex]);
  const prevWindowRef = import_react5.useRef(null);
  const lastAppliedRestoreTokenRef = import_react5.useRef(null);
  const lastEndBoundaryRef = import_react5.useRef(null);
  const lastStartBoundaryRef = import_react5.useRef(null);
  const lastWindowBoundaryIdentityRef = import_react5.useRef("");
  const suppressAutoPaginationRef = import_react5.useRef(true);
  const lastUserScrollDirRef = import_react5.useRef(null);
  const firstKey = itemKeys[0] ?? null;
  const lastKey = itemKeys.length > 0 ? itemKeys[itemKeys.length - 1] ?? null : null;
  const windowBoundaryIdentity = `${String(generation)}:${firstKey ?? ""}:${lastKey ?? ""}`;
  import_react5.useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el)
      return;
    const measure = () => {
      if (el.clientHeight > 0 && el.clientHeight !== viewportHeightRef.current) {
        viewportHeightRef.current = el.clientHeight;
        setViewportHeight(el.clientHeight);
      }
    };
    measure();
    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      const nextHeight = entry?.contentRect?.height ?? el.clientHeight;
      if (nextHeight > 0 && nextHeight !== viewportHeightRef.current) {
        viewportHeightRef.current = nextHeight;
        setViewportHeight(nextHeight);
      }
    });
    observer.observe(el);
    return () => {
      observer.disconnect();
    };
  }, []);
  import_react5.useLayoutEffect(() => {
    if (!stickyHeader) {
      setMeasuredStickyHeight(0);
      return;
    }
    if (stickyHeaderHeight !== undefined && Number.isFinite(stickyHeaderHeight)) {
      return;
    }
    const headerEl = stickyHeaderRef.current;
    if (!headerEl)
      return;
    const measureHeader = () => {
      const rectHeight = headerEl.getBoundingClientRect?.().height ?? 0;
      const h = headerEl.offsetHeight || headerEl.clientHeight || rectHeight || 0;
      if (Number.isFinite(h) && h >= 0) {
        setMeasuredStickyHeight((prev) => prev === h ? prev : h);
      }
    };
    measureHeader();
    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      const nextH = entry?.contentRect?.height ?? headerEl.offsetHeight ?? headerEl.clientHeight ?? 0;
      if (Number.isFinite(nextH) && nextH >= 0) {
        setMeasuredStickyHeight((prev) => prev === nextH ? prev : nextH);
      }
    });
    observer.observe(headerEl);
    return () => {
      observer.disconnect();
    };
  }, [stickyHeader, stickyHeaderHeight]);
  import_react5.useLayoutEffect(() => {
    const el = scrollContainerRef.current;
    let appliedScrollTop = null;
    const liveContainerHeight = el && el.clientHeight > 0 ? el.clientHeight : viewportHeightRef.current;
    const liveEffectiveViewport = Math.max(0, liveContainerHeight - effectiveStickyHeight);
    const maxScrollTop = Math.max(0, layout.totalHeight - liveEffectiveViewport);
    if (restoreAnchor && restoreAnchor.token !== lastAppliedRestoreTokenRef.current) {
      const targetIndex = keyToIndex.get(restoreAnchor.key);
      if (targetIndex !== undefined) {
        const itemTop = layout.itemOffsets[targetIndex];
        if (itemTop !== undefined) {
          const targetScrollTop = Math.max(0, itemTop + (restoreAnchor.pixelOffset ?? 0));
          lastAppliedRestoreTokenRef.current = restoreAnchor.token;
          appliedScrollTop = Math.min(targetScrollTop, maxScrollTop);
        }
      }
    }
    if (appliedScrollTop === null) {
      const prev = prevWindowRef.current;
      if (prev && (prev.keys !== itemKeys || prev.itemOffsets !== layout.itemOffsets)) {
        const comp = computeWindowShiftCompensation({
          prevGeneration: prev.generation,
          nextGeneration: generation,
          prevKeys: prev.keys,
          nextKeys: itemKeys,
          prevItemOffsets: prev.itemOffsets,
          nextItemOffsets: layout.itemOffsets,
          anchorKey: prev.firstVisibleKey,
          fallbackAnchorKeys: prev.visibleKeys,
          currentScrollTop: scrollTopRef.current
        });
        if (comp.adjusted) {
          appliedScrollTop = Math.max(0, Math.min(comp.nextScrollTop, maxScrollTop));
        }
      }
    }
    if (appliedScrollTop !== null) {
      suppressAutoPaginationRef.current = true;
      let actualScrollTop = appliedScrollTop;
      if (el) {
        if (el.scrollTop !== appliedScrollTop) {
          el.scrollTop = appliedScrollTop;
        }
        actualScrollTop = Math.max(0, Math.min(el.scrollTop, maxScrollTop));
      }
      scrollTopRef.current = actualScrollTop;
      setScrollTop(actualScrollTop);
    }
    const effectiveScroll = scrollTopRef.current;
    const effectiveRange = appliedScrollTop !== null ? computeVirtualRange({
      layout,
      scrollTop: effectiveScroll,
      viewportHeight: effectiveViewportHeightRef.current,
      overscan
    }) : range;
    const effectiveFirstVisibleKey = effectiveRange.firstVisibleItemIndex !== null ? itemKeys[effectiveRange.firstVisibleItemIndex] ?? null : null;
    const effectiveVisibleKeys = effectiveRange.visibleStartIndex >= 0 && effectiveRange.visibleEndIndex > effectiveRange.visibleStartIndex ? itemKeys.slice(effectiveRange.visibleStartIndex, effectiveRange.visibleEndIndex) : [];
    prevWindowRef.current = {
      generation,
      firstKey,
      lastKey,
      keys: itemKeys,
      itemOffsets: layout.itemOffsets,
      firstVisibleKey: effectiveFirstVisibleKey,
      visibleKeys: effectiveVisibleKeys
    };
  }, [
    effectiveViewportHeight,
    firstKey,
    generation,
    itemKeys,
    keyToIndex,
    lastKey,
    layout,
    overscan,
    range,
    restoreAnchor
  ]);
  if (lastWindowBoundaryIdentityRef.current !== windowBoundaryIdentity) {
    lastWindowBoundaryIdentityRef.current = windowBoundaryIdentity;
    lastEndBoundaryRef.current = null;
    lastStartBoundaryRef.current = null;
    suppressAutoPaginationRef.current = true;
  }
  const onReachEndRef = import_react5.useRef(onReachEnd);
  onReachEndRef.current = onReachEnd;
  const onReachStartRef = import_react5.useRef(onReachStart);
  onReachStartRef.current = onReachStart;
  const endThreshold = reachEndThresholdPx ?? sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT) * 6;
  const startThreshold = reachStartThresholdPx ?? sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT) * 6;
  import_react5.useEffect(() => {
    if (loading || items.length === 0 || firstKey === null || lastKey === null)
      return;
    if (suppressAutoPaginationRef.current)
      return;
    const currentScroll = scrollTopRef.current;
    const currentViewport = effectiveViewportHeightRef.current;
    const distanceFromBottom = layout.totalHeight - (currentScroll + currentViewport);
    if (hasNext && onReachEndRef.current && lastUserScrollDirRef.current !== "up" && distanceFromBottom <= endThreshold) {
      const endToken = `${String(generation)}:end:${firstKey}:${lastKey}`;
      if (lastEndBoundaryRef.current !== endToken) {
        lastEndBoundaryRef.current = endToken;
        onReachEndRef.current();
      }
    }
    if (hasPrevious && onReachStartRef.current && lastUserScrollDirRef.current !== "down" && currentScroll <= startThreshold) {
      const startToken = `${String(generation)}:start:${firstKey}:${lastKey}`;
      if (lastStartBoundaryRef.current !== startToken) {
        lastStartBoundaryRef.current = startToken;
        onReachStartRef.current();
      }
    }
  }, [
    effectiveViewportHeight,
    endThreshold,
    firstKey,
    generation,
    hasNext,
    hasPrevious,
    items.length,
    lastKey,
    layout.totalHeight,
    loading,
    scrollTop,
    startThreshold
  ]);
  const onViewportChangeRef = import_react5.useRef(onViewportChange);
  onViewportChangeRef.current = onViewportChange;
  const pendingViewportRef = import_react5.useRef(null);
  const lastEmittedViewportRef = import_react5.useRef(null);
  const rafIdRef = import_react5.useRef(null);
  const timeoutIdRef = import_react5.useRef(null);
  const cancelScheduledViewportNotify = import_react5.useCallback(() => {
    if (rafIdRef.current !== null && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(rafIdRef.current);
      rafIdRef.current = null;
    }
    if (timeoutIdRef.current !== null) {
      clearTimeout(timeoutIdRef.current);
      timeoutIdRef.current = null;
    }
  }, []);
  import_react5.useEffect(() => cancelScheduledViewportNotify, [cancelScheduledViewportNotify]);
  import_react5.useEffect(() => {
    if (!onViewportChangeRef.current)
      return;
    const nextChange = {
      firstVisibleKey: currentFirstVisibleKey,
      visibleKeys: currentVisibleKeys,
      pixelOffset: range.firstVisiblePixelOffset
    };
    if (areViewportChangesEqual(lastEmittedViewportRef.current, nextChange)) {
      pendingViewportRef.current = null;
      return;
    }
    pendingViewportRef.current = nextChange;
    const flush = () => {
      rafIdRef.current = null;
      timeoutIdRef.current = null;
      const pending = pendingViewportRef.current;
      if (!pending || !onViewportChangeRef.current)
        return;
      if (areViewportChangesEqual(lastEmittedViewportRef.current, pending)) {
        pendingViewportRef.current = null;
        return;
      }
      pendingViewportRef.current = null;
      lastEmittedViewportRef.current = pending;
      onViewportChangeRef.current(pending);
    };
    if (rafIdRef.current !== null || timeoutIdRef.current !== null) {
      return;
    }
    if (typeof requestAnimationFrame === "function") {
      rafIdRef.current = requestAnimationFrame(flush);
    } else {
      timeoutIdRef.current = setTimeout(flush, 16);
    }
  }, [currentFirstVisibleKey, currentVisibleKeys, range.firstVisiblePixelOffset]);
  const handleScroll = import_react5.useCallback((event) => {
    const nextScrollTop = Math.max(0, event.currentTarget.scrollTop);
    if (nextScrollTop === scrollTopRef.current)
      return;
    lastUserScrollDirRef.current = nextScrollTop > scrollTopRef.current ? "down" : "up";
    suppressAutoPaginationRef.current = false;
    scrollTopRef.current = nextScrollTop;
    setScrollTop(nextScrollTop);
  }, []);
  const ensureIndexVisible = import_react5.useCallback((index) => {
    const top = layout.itemOffsets[index];
    const height = layout.itemHeights[index];
    if (top === undefined || height === undefined)
      return;
    const currentScroll = scrollTopRef.current;
    const currentViewport = effectiveViewportHeightRef.current;
    const maxScrollTop = Math.max(0, layout.totalHeight - currentViewport);
    let nextScroll = null;
    if (top < currentScroll) {
      nextScroll = Math.max(0, Math.min(top, maxScrollTop));
    } else if (top + height > currentScroll + currentViewport) {
      nextScroll = Math.max(0, Math.min(top + height - currentViewport, maxScrollTop));
    }
    if (nextScroll !== null && nextScroll !== currentScroll) {
      lastUserScrollDirRef.current = nextScroll > currentScroll ? "down" : "up";
      suppressAutoPaginationRef.current = false;
      let actualScroll = nextScroll;
      if (scrollContainerRef.current) {
        scrollContainerRef.current.scrollTop = nextScroll;
        actualScroll = Math.max(0, Math.min(scrollContainerRef.current.scrollTop, maxScrollTop));
      }
      scrollTopRef.current = actualScroll;
      setScrollTop(actualScroll);
    }
  }, [layout.itemHeights, layout.itemOffsets, layout.totalHeight]);
  const handleKeyDown = import_react5.useCallback((event) => {
    if (isEditableEventTarget(event.target))
      return;
    if (event.nativeEvent?.isComposing)
      return;
    const currentIndex = selectedKey ? keyToIndex.get(selectedKey) ?? -1 : -1;
    const selectIndex = (nextIndex) => {
      const clamped = Math.max(0, Math.min(items.length - 1, nextIndex));
      const item = items[clamped];
      const key = itemKeys[clamped];
      if (item === undefined || key === undefined)
        return;
      ensureIndexVisible(clamped);
      onSelectKey?.(key, item, clamped);
    };
    if (event.key === "ArrowDown") {
      event.preventDefault();
      if (items.length > 0) {
        selectIndex(currentIndex < 0 ? 0 : currentIndex + 1);
      }
      return;
    }
    if (event.key === "ArrowUp") {
      event.preventDefault();
      if (items.length > 0) {
        selectIndex(currentIndex <= 0 ? 0 : currentIndex - 1);
      }
      return;
    }
    if (event.key === "PageDown") {
      event.preventDefault();
      if (items.length > 0) {
        const step = Math.max(1, Math.floor(effectiveViewportHeightRef.current / sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT)));
        selectIndex(currentIndex < 0 ? 0 : currentIndex + step);
      }
      return;
    }
    if (event.key === "PageUp") {
      event.preventDefault();
      if (items.length > 0) {
        const step = Math.max(1, Math.floor(effectiveViewportHeightRef.current / sanitizeHeight(rowHeight, DEFAULT_ROW_HEIGHT)));
        selectIndex(currentIndex < 0 ? 0 : currentIndex - step);
      }
      return;
    }
    if (event.key === "Home") {
      event.preventDefault();
      if (items.length > 0) {
        selectIndex(0);
      }
      return;
    }
    if (event.key === "End") {
      event.preventDefault();
      if (items.length > 0) {
        selectIndex(items.length - 1);
      }
      return;
    }
    if (event.key === "Enter" && selectedKey && currentIndex >= 0) {
      const item = items[currentIndex];
      if (item !== undefined) {
        event.preventDefault();
        onActivateKey?.(selectedKey, item, currentIndex);
      }
      return;
    }
    onKeyShortcut?.(event, selectedKey ?? null);
  }, [
    ensureIndexVisible,
    itemKeys,
    items,
    keyToIndex,
    onActivateKey,
    onKeyShortcut,
    onSelectKey,
    rowHeight,
    selectedKey
  ]);
  const visibleEntries = layout.entries.slice(range.startEntryIndex, range.endEntryIndex);
  return /* @__PURE__ */ jsx_runtime5.jsxs("div", {
    ref: scrollContainerRef,
    role: "listbox",
    "aria-label": ariaLabel,
    tabIndex: 0,
    className: className ? `trove-vlist ${className}` : "trove-vlist",
    "data-testid": "virtualized-list",
    "data-total-items": items.length,
    "data-rendered-entries": visibleEntries.length,
    onScroll: handleScroll,
    onKeyDown: handleKeyDown,
    children: [
      stickyHeader && /* @__PURE__ */ jsx_runtime5.jsx("div", {
        ref: stickyHeaderRef,
        className: "trove-vlist-sticky-header",
        "data-testid": "virtualized-list-sticky-header",
        children: stickyHeader
      }),
      /* @__PURE__ */ jsx_runtime5.jsx("div", {
        className: "trove-vlist-spacer",
        "data-testid": "virtualized-list-spacer",
        style: { height: `${layout.totalHeight}px` },
        children: visibleEntries.map((entry) => {
          if (entry.kind === "section") {
            const { section, sectionIndex } = entry;
            return /* @__PURE__ */ jsx_runtime5.jsx("div", {
              role: "presentation",
              className: "trove-vlist-section",
              "data-section-id": section.id,
              "data-section-level": section.level ?? 0,
              style: {
                height: `${entry.height}px`,
                transform: `translate3d(0, ${entry.top}px, 0)`
              },
              children: renderSectionHeader ? renderSectionHeader(section, sectionIndex) : /* @__PURE__ */ jsx_runtime5.jsxs("div", {
                className: "trove-vlist-section-inner",
                children: [
                  /* @__PURE__ */ jsx_runtime5.jsxs("span", {
                    className: "trove-vlist-section-title",
                    children: [
                      section.title,
                      section.continuedFromPrevious ? " (continued)" : ""
                    ]
                  }),
                  /* @__PURE__ */ jsx_runtime5.jsx("span", {
                    className: "trove-vlist-section-count",
                    children: section.totalItems ?? section.count
                  })
                ]
              })
            }, `section:${section.id}`);
          }
          const item = items[entry.itemIndex];
          const key = itemKeys[entry.itemIndex];
          if (item === undefined || key === undefined)
            return null;
          const isSelected = selectedKey === key;
          return /* @__PURE__ */ jsx_runtime5.jsx("div", {
            role: "option",
            "aria-selected": isSelected,
            tabIndex: isSelected ? 0 : -1,
            "data-row-id": key,
            "data-item-index": entry.itemIndex,
            className: "trove-vlist-item",
            style: {
              height: `${entry.height}px`,
              transform: `translate3d(0, ${entry.top}px, 0)`
            },
            onClick: () => onSelectKey?.(key, item, entry.itemIndex),
            onDoubleClick: () => onActivateKey?.(key, item, entry.itemIndex),
            children: renderItem(item, entry.itemIndex, { key, selected: isSelected })
          }, key);
        })
      })
    ]
  });
}
// packages/components/src/VirtualizedGrid.tsx
var import_react6 = __toESM(require_react(), 1);
var jsx_runtime6 = __toESM(require_jsx_runtime(), 1);
var DEFAULT_TILE_WIDTH = 180;
var DEFAULT_MIN_TILE_WIDTH = 120;
var DEFAULT_GAP = 12;
var DEFAULT_PADDING = 12;
var DEFAULT_ASPECT_RATIO = 1;
var DEFAULT_FOOTER_HEIGHT = 44;
var DEFAULT_OVERSCAN_ROWS = 3;
var DEFAULT_FALLBACK_WIDTH = 800;
var DEFAULT_ESTIMATED_VIEWPORT_HEIGHT2 = 600;
function sanitizePositive(value, fallback) {
  return value !== undefined && Number.isFinite(value) && value > 0 ? value : fallback;
}
function sanitizeNonNegative(value, fallback) {
  return value !== undefined && Number.isFinite(value) && value >= 0 ? value : fallback;
}
function computeGridMetrics({
  containerWidth,
  itemCount,
  tileWidth = DEFAULT_TILE_WIDTH,
  minTileWidth = DEFAULT_MIN_TILE_WIDTH,
  gap = DEFAULT_GAP,
  padding = DEFAULT_PADDING,
  aspectRatio = DEFAULT_ASPECT_RATIO,
  footerHeight = DEFAULT_FOOTER_HEIGHT,
  tileHeight
}) {
  const safeContainerWidth = sanitizePositive(containerWidth, DEFAULT_FALLBACK_WIDTH);
  const safeCount = Math.max(0, Math.trunc(itemCount));
  const safeGap = sanitizeNonNegative(gap, DEFAULT_GAP);
  const safePadding = sanitizeNonNegative(padding, DEFAULT_PADDING);
  const safeMinTileWidth = sanitizePositive(minTileWidth, DEFAULT_MIN_TILE_WIDTH);
  const targetTileWidth = Math.max(safeMinTileWidth, sanitizePositive(tileWidth, safeMinTileWidth));
  const safeAspectRatio = sanitizePositive(aspectRatio, DEFAULT_ASPECT_RATIO);
  const safeFooterHeight = sanitizeNonNegative(footerHeight, DEFAULT_FOOTER_HEIGHT);
  const innerWidth = Math.max(1, safeContainerWidth - safePadding * 2);
  const columnCount = Math.max(1, Math.floor((innerWidth + safeGap) / (targetTileWidth + safeGap)));
  const actualTileWidth = Math.max(1, (innerWidth - Math.max(0, columnCount - 1) * safeGap) / columnCount);
  const actualTileHeight = tileHeight !== undefined && Number.isFinite(tileHeight) && tileHeight > 0 ? tileHeight : Math.max(1, Math.round(actualTileWidth / safeAspectRatio) + safeFooterHeight);
  const rowCount = safeCount === 0 ? 0 : Math.ceil(safeCount / columnCount);
  const rowPitch = actualTileHeight + safeGap;
  const totalHeight = rowCount === 0 ? safePadding * 2 : safePadding * 2 + rowCount * actualTileHeight + Math.max(0, rowCount - 1) * safeGap;
  return {
    containerWidth: safeContainerWidth,
    columnCount,
    rowCount,
    tileWidth: actualTileWidth,
    tileHeight: actualTileHeight,
    rowPitch,
    gap: safeGap,
    padding: safePadding,
    totalHeight
  };
}
function computeGridVirtualRange({
  metrics,
  itemCount,
  scrollTop,
  viewportHeight,
  overscanRows = DEFAULT_OVERSCAN_ROWS
}) {
  const safeCount = Math.max(0, Math.trunc(itemCount));
  const safeOverscan = Math.max(0, Math.trunc(overscanRows));
  if (safeCount === 0 || metrics.rowCount === 0) {
    return {
      startRow: 0,
      endRow: 0,
      visibleStartRow: 0,
      visibleEndRow: 0,
      startIndex: 0,
      endIndex: 0,
      visibleStartIndex: -1,
      visibleEndIndex: 0,
      firstVisibleIndex: null,
      firstVisiblePixelOffset: 0,
      totalHeight: metrics.totalHeight
    };
  }
  const effectiveScrollTop = Math.max(0, Number.isFinite(scrollTop) ? scrollTop : 0);
  const effectiveViewportHeight = Math.max(0, Number.isFinite(viewportHeight) ? viewportHeight : 0);
  const relTop = effectiveScrollTop - metrics.padding;
  let visibleStartRow;
  if (relTop <= 0) {
    visibleStartRow = 0;
  } else {
    const candidate = Math.floor(relTop / metrics.rowPitch);
    const rowBottom = candidate * metrics.rowPitch + metrics.tileHeight;
    visibleStartRow = Math.min(metrics.rowCount, rowBottom > relTop ? candidate : candidate + 1);
  }
  const relBottom = effectiveScrollTop + effectiveViewportHeight - metrics.padding;
  const visibleEndRow = effectiveViewportHeight <= 0 || relBottom <= 0 ? visibleStartRow : Math.max(visibleStartRow, Math.min(metrics.rowCount, Math.ceil(relBottom / metrics.rowPitch)));
  const startRow = Math.max(0, visibleStartRow - safeOverscan);
  const endRow = Math.min(metrics.rowCount, visibleEndRow + safeOverscan);
  const startIndex = Math.min(safeCount, startRow * metrics.columnCount);
  const endIndex = Math.min(safeCount, endRow * metrics.columnCount);
  const hasVisibleRows = visibleStartRow < visibleEndRow;
  const visibleStartIndex = hasVisibleRows ? Math.min(safeCount, visibleStartRow * metrics.columnCount) : -1;
  const visibleEndIndex = hasVisibleRows ? Math.min(safeCount, visibleEndRow * metrics.columnCount) : 0;
  const firstVisibleIndex = visibleStartIndex >= 0 && visibleStartIndex < safeCount ? visibleStartIndex : null;
  const firstVisibleRowTop = metrics.padding + visibleStartRow * metrics.rowPitch;
  const firstVisiblePixelOffset = firstVisibleIndex !== null ? effectiveScrollTop - firstVisibleRowTop : 0;
  return {
    startRow,
    endRow,
    visibleStartRow,
    visibleEndRow,
    startIndex,
    endIndex,
    visibleStartIndex,
    visibleEndIndex,
    firstVisibleIndex,
    firstVisiblePixelOffset,
    totalHeight: metrics.totalHeight
  };
}
function computeGridShiftCompensation({
  prevGeneration,
  nextGeneration,
  prevKeys,
  nextKeys,
  prevMetrics,
  nextMetrics,
  anchorKey,
  fallbackAnchorKeys,
  currentScrollTop
}) {
  const safeScrollTop = Math.max(0, Number.isFinite(currentScrollTop) ? currentScrollTop : 0);
  const noop = {
    adjusted: false,
    reason: "none",
    anchorKey: null,
    prevRowTop: null,
    nextRowTop: null,
    deltaPx: 0,
    nextScrollTop: safeScrollTop
  };
  if (prevGeneration !== undefined && nextGeneration !== undefined && prevGeneration !== nextGeneration) {
    return noop;
  }
  if (prevKeys.length === 0 || nextKeys.length === 0) {
    return noop;
  }
  const windowShifted = prevKeys[0] !== nextKeys[0];
  const layoutChanged = prevMetrics.columnCount !== nextMetrics.columnCount || prevMetrics.rowPitch !== nextMetrics.rowPitch || prevMetrics.padding !== nextMetrics.padding;
  if (!windowShifted && !layoutChanged) {
    return noop;
  }
  if (!windowShifted && safeScrollTop === 0) {
    return noop;
  }
  const candidates = [];
  if (anchorKey)
    candidates.push(anchorKey);
  if (fallbackAnchorKeys) {
    for (const key of fallbackAnchorKeys) {
      if (key && !candidates.includes(key)) {
        candidates.push(key);
      }
    }
  }
  if (candidates.length === 0) {
    return noop;
  }
  const prevIndexByKey = new Map;
  for (let i = 0;i < prevKeys.length; i += 1) {
    prevIndexByKey.set(prevKeys[i], i);
  }
  const nextIndexByKey = new Map;
  for (let i = 0;i < nextKeys.length; i += 1) {
    nextIndexByKey.set(nextKeys[i], i);
  }
  for (const candidate of candidates) {
    const prevIdx = prevIndexByKey.get(candidate);
    const nextIdx = nextIndexByKey.get(candidate);
    if (prevIdx === undefined || nextIdx === undefined)
      continue;
    const prevRow = Math.floor(prevIdx / prevMetrics.columnCount);
    const nextRow = Math.floor(nextIdx / nextMetrics.columnCount);
    const prevRowTop = prevMetrics.padding + prevRow * prevMetrics.rowPitch;
    const nextRowTop = nextMetrics.padding + nextRow * nextMetrics.rowPitch;
    let nextScrollTop;
    if (prevMetrics.rowPitch === nextMetrics.rowPitch) {
      nextScrollTop = Math.max(0, safeScrollTop + (nextRowTop - prevRowTop));
    } else {
      const subRowOffset = Math.max(0, Math.min(prevMetrics.rowPitch, safeScrollTop - prevRowTop));
      const scaledOffset = Math.round(subRowOffset / prevMetrics.rowPitch * nextMetrics.rowPitch);
      nextScrollTop = Math.max(0, nextRowTop + scaledOffset);
    }
    const deltaPx = nextScrollTop - safeScrollTop;
    if (deltaPx === 0) {
      return {
        adjusted: false,
        reason: "none",
        anchorKey: candidate,
        prevRowTop,
        nextRowTop,
        deltaPx: 0,
        nextScrollTop: safeScrollTop
      };
    }
    return {
      adjusted: true,
      reason: windowShifted ? "window_shift" : "layout_change",
      anchorKey: candidate,
      prevRowTop,
      nextRowTop,
      deltaPx,
      nextScrollTop
    };
  }
  return noop;
}
function areViewportChangesEqual2(prev, next) {
  if (!prev)
    return false;
  if (prev.firstVisibleKey !== next.firstVisibleKey)
    return false;
  if (Math.round(prev.pixelOffset) !== Math.round(next.pixelOffset))
    return false;
  if (prev.visibleKeys.length !== next.visibleKeys.length)
    return false;
  for (let i = 0;i < prev.visibleKeys.length; i += 1) {
    if (prev.visibleKeys[i] !== next.visibleKeys[i])
      return false;
  }
  return true;
}
function VirtualizedGrid({
  items,
  getItemKey,
  renderTile,
  tileWidth = DEFAULT_TILE_WIDTH,
  minTileWidth = DEFAULT_MIN_TILE_WIDTH,
  gap = DEFAULT_GAP,
  padding = DEFAULT_PADDING,
  aspectRatio = DEFAULT_ASPECT_RATIO,
  footerHeight = DEFAULT_FOOTER_HEIGHT,
  tileHeight,
  overscanRows = DEFAULT_OVERSCAN_ROWS,
  fallbackWidth = DEFAULT_FALLBACK_WIDTH,
  estimatedViewportHeight = DEFAULT_ESTIMATED_VIEWPORT_HEIGHT2,
  generation = 0,
  hasNext = true,
  hasPrevious = true,
  loading = false,
  reachEndThresholdPx,
  reachStartThresholdPx,
  onReachEnd,
  onReachStart,
  onViewportChange,
  restoreAnchor,
  selectedKey,
  onSelectKey,
  onActivateKey,
  onKeyShortcut,
  ariaLabel = "Virtualized grid",
  className
}) {
  const scrollContainerRef = import_react6.useRef(null);
  const [scrollTop, setScrollTop] = import_react6.useState(0);
  const [containerSize, setContainerSize] = import_react6.useState(() => ({
    width: sanitizePositive(fallbackWidth, DEFAULT_FALLBACK_WIDTH),
    height: sanitizePositive(estimatedViewportHeight, DEFAULT_ESTIMATED_VIEWPORT_HEIGHT2)
  }));
  const scrollTopRef = import_react6.useRef(0);
  const containerSizeRef = import_react6.useRef(containerSize);
  containerSizeRef.current = containerSize;
  const itemKeys = import_react6.useMemo(() => items.map((item, idx) => getItemKey(item, idx)), [getItemKey, items]);
  const keyToIndex = import_react6.useMemo(() => {
    const map = new Map;
    for (let i = 0;i < itemKeys.length; i += 1) {
      map.set(itemKeys[i], i);
    }
    return map;
  }, [itemKeys]);
  const metrics = import_react6.useMemo(() => computeGridMetrics({
    containerWidth: containerSize.width,
    itemCount: items.length,
    tileWidth,
    minTileWidth,
    gap,
    padding,
    aspectRatio,
    footerHeight,
    ...tileHeight !== undefined ? { tileHeight } : {}
  }), [
    aspectRatio,
    containerSize.width,
    footerHeight,
    gap,
    items.length,
    minTileWidth,
    padding,
    tileHeight,
    tileWidth
  ]);
  const range = import_react6.useMemo(() => computeGridVirtualRange({
    metrics,
    itemCount: items.length,
    scrollTop,
    viewportHeight: containerSize.height,
    overscanRows
  }), [containerSize.height, items.length, metrics, overscanRows, scrollTop]);
  const currentFirstVisibleKey = range.firstVisibleIndex !== null ? itemKeys[range.firstVisibleIndex] ?? null : null;
  const currentVisibleKeys = import_react6.useMemo(() => {
    if (range.visibleStartIndex < 0 || range.visibleEndIndex <= range.visibleStartIndex) {
      return [];
    }
    return itemKeys.slice(range.visibleStartIndex, range.visibleEndIndex);
  }, [itemKeys, range.visibleEndIndex, range.visibleStartIndex]);
  const prevStateRef = import_react6.useRef(null);
  const lastAppliedRestoreTokenRef = import_react6.useRef(null);
  const lastEndBoundaryRef = import_react6.useRef(null);
  const lastStartBoundaryRef = import_react6.useRef(null);
  const lastWindowBoundaryIdentityRef = import_react6.useRef("");
  const suppressAutoPaginationRef = import_react6.useRef(true);
  const lastUserScrollDirRef = import_react6.useRef(null);
  const pinnedAnchorRef = import_react6.useRef(null);
  const firstKey = itemKeys[0] ?? null;
  const lastKey = itemKeys.length > 0 ? itemKeys[itemKeys.length - 1] ?? null : null;
  const windowBoundaryIdentity = `${String(generation)}:${firstKey ?? ""}:${lastKey ?? ""}`;
  import_react6.useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el)
      return;
    const updateSize = (w, h) => {
      const nextWidth = w > 0 ? w : containerSizeRef.current.width;
      const nextHeight = h > 0 ? h : containerSizeRef.current.height;
      if (nextWidth !== containerSizeRef.current.width || nextHeight !== containerSizeRef.current.height) {
        const next = { width: nextWidth, height: nextHeight };
        containerSizeRef.current = next;
        setContainerSize(next);
      }
    };
    updateSize(el.clientWidth, el.clientHeight);
    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const observer = new ResizeObserver((entries) => {
      const entry = entries[0];
      updateSize(entry?.contentRect?.width ?? el.clientWidth, entry?.contentRect?.height ?? el.clientHeight);
    });
    observer.observe(el);
    return () => {
      observer.disconnect();
    };
  }, []);
  import_react6.useLayoutEffect(() => {
    const el = scrollContainerRef.current;
    let appliedScrollTop = null;
    const liveViewportHeight = el && el.clientHeight > 0 ? el.clientHeight : containerSizeRef.current.height;
    const maxScrollTop = Math.max(0, metrics.totalHeight - liveViewportHeight);
    const prev = prevStateRef.current;
    if (prev && prev.generation !== generation) {
      pinnedAnchorRef.current = null;
    }
    if (restoreAnchor && restoreAnchor.token !== lastAppliedRestoreTokenRef.current) {
      const targetIndex = keyToIndex.get(restoreAnchor.key);
      if (targetIndex !== undefined) {
        const row = Math.floor(targetIndex / metrics.columnCount);
        const rowTop = metrics.padding + row * metrics.rowPitch;
        const rawPixelOffset = restoreAnchor.pixelOffset ?? 0;
        const targetScrollTop = Math.max(0, rowTop + rawPixelOffset);
        lastAppliedRestoreTokenRef.current = restoreAnchor.token;
        pinnedAnchorRef.current = {
          key: restoreAnchor.key,
          subRowFraction: Math.max(0, Math.min(1, rawPixelOffset / metrics.rowPitch))
        };
        appliedScrollTop = Math.min(targetScrollTop, maxScrollTop);
      }
    }
    if (appliedScrollTop === null && prev && prev.generation === generation) {
      const windowShifted = prev.firstKey !== firstKey;
      const layoutChanged = prev.metrics.columnCount !== metrics.columnCount || prev.metrics.rowPitch !== metrics.rowPitch || prev.metrics.padding !== metrics.padding;
      if (!windowShifted && layoutChanged && scrollTopRef.current > 0) {
        if (pinnedAnchorRef.current === null && prev.firstVisibleKey !== null) {
          const prevIdx = prev.keys.indexOf(prev.firstVisibleKey);
          if (prevIdx >= 0) {
            const prevRow = Math.floor(prevIdx / prev.metrics.columnCount);
            const prevRowTop = prev.metrics.padding + prevRow * prev.metrics.rowPitch;
            const subRowOffset = Math.max(0, Math.min(prev.metrics.rowPitch, scrollTopRef.current - prevRowTop));
            pinnedAnchorRef.current = {
              key: prev.firstVisibleKey,
              subRowFraction: subRowOffset / prev.metrics.rowPitch
            };
          }
        }
        const pinned = pinnedAnchorRef.current;
        if (pinned !== null) {
          const nextIdx = keyToIndex.get(pinned.key);
          if (nextIdx !== undefined) {
            const nextRow = Math.floor(nextIdx / metrics.columnCount);
            const nextRowTop = metrics.padding + nextRow * metrics.rowPitch;
            const target = Math.max(0, nextRowTop + Math.round(pinned.subRowFraction * metrics.rowPitch));
            const clamped = Math.min(target, maxScrollTop);
            if (clamped !== scrollTopRef.current) {
              appliedScrollTop = clamped;
            }
          } else {
            pinnedAnchorRef.current = null;
          }
        }
      }
      if (appliedScrollTop === null && (windowShifted || layoutChanged && pinnedAnchorRef.current === null)) {
        const comp = computeGridShiftCompensation({
          prevGeneration: prev.generation,
          nextGeneration: generation,
          prevKeys: prev.keys,
          nextKeys: itemKeys,
          prevMetrics: prev.metrics,
          nextMetrics: metrics,
          anchorKey: pinnedAnchorRef.current?.key ?? prev.firstVisibleKey,
          fallbackAnchorKeys: prev.visibleKeys,
          currentScrollTop: scrollTopRef.current
        });
        if (comp.adjusted) {
          appliedScrollTop = Math.max(0, Math.min(comp.nextScrollTop, maxScrollTop));
        }
      }
    }
    if (appliedScrollTop !== null) {
      suppressAutoPaginationRef.current = true;
      let actualScrollTop = appliedScrollTop;
      if (el) {
        if (el.scrollTop !== appliedScrollTop) {
          el.scrollTop = appliedScrollTop;
        }
        actualScrollTop = Math.max(0, Math.min(el.scrollTop, maxScrollTop));
      }
      scrollTopRef.current = actualScrollTop;
      setScrollTop(actualScrollTop);
    }
    const effectiveRange = appliedScrollTop !== null ? computeGridVirtualRange({
      metrics,
      itemCount: items.length,
      scrollTop: scrollTopRef.current,
      viewportHeight: liveViewportHeight,
      overscanRows
    }) : range;
    const effectiveFirstVisibleKey = effectiveRange.firstVisibleIndex !== null ? itemKeys[effectiveRange.firstVisibleIndex] ?? null : null;
    const effectiveVisibleKeys = effectiveRange.visibleStartIndex >= 0 && effectiveRange.visibleEndIndex > effectiveRange.visibleStartIndex ? itemKeys.slice(effectiveRange.visibleStartIndex, effectiveRange.visibleEndIndex) : [];
    prevStateRef.current = {
      generation,
      firstKey,
      lastKey,
      keys: itemKeys,
      metrics,
      firstVisibleKey: effectiveFirstVisibleKey,
      visibleKeys: effectiveVisibleKeys
    };
  }, [
    firstKey,
    generation,
    itemKeys,
    items.length,
    keyToIndex,
    lastKey,
    metrics,
    overscanRows,
    range,
    restoreAnchor
  ]);
  if (lastWindowBoundaryIdentityRef.current !== windowBoundaryIdentity) {
    lastWindowBoundaryIdentityRef.current = windowBoundaryIdentity;
    lastEndBoundaryRef.current = null;
    lastStartBoundaryRef.current = null;
    suppressAutoPaginationRef.current = true;
  }
  const onReachEndRef = import_react6.useRef(onReachEnd);
  onReachEndRef.current = onReachEnd;
  const onReachStartRef = import_react6.useRef(onReachStart);
  onReachStartRef.current = onReachStart;
  const endThreshold = reachEndThresholdPx ?? metrics.rowPitch * 2;
  const startThreshold = reachStartThresholdPx ?? metrics.rowPitch * 2;
  import_react6.useEffect(() => {
    if (loading || items.length === 0 || firstKey === null || lastKey === null)
      return;
    if (suppressAutoPaginationRef.current)
      return;
    const currentScroll = scrollTopRef.current;
    const currentViewport = containerSizeRef.current.height;
    const distanceFromBottom = metrics.totalHeight - (currentScroll + currentViewport);
    if (hasNext && onReachEndRef.current && lastUserScrollDirRef.current !== "up" && distanceFromBottom <= endThreshold) {
      const endToken = `${String(generation)}:end:${firstKey}:${lastKey}`;
      if (lastEndBoundaryRef.current !== endToken) {
        lastEndBoundaryRef.current = endToken;
        onReachEndRef.current();
      }
    }
    if (hasPrevious && onReachStartRef.current && lastUserScrollDirRef.current !== "down" && currentScroll <= startThreshold) {
      const startToken = `${String(generation)}:start:${firstKey}:${lastKey}`;
      if (lastStartBoundaryRef.current !== startToken) {
        lastStartBoundaryRef.current = startToken;
        onReachStartRef.current();
      }
    }
  }, [
    endThreshold,
    firstKey,
    generation,
    hasNext,
    hasPrevious,
    items.length,
    lastKey,
    loading,
    metrics.totalHeight,
    scrollTop,
    startThreshold,
    containerSize.height
  ]);
  const onViewportChangeRef = import_react6.useRef(onViewportChange);
  onViewportChangeRef.current = onViewportChange;
  const pendingViewportRef = import_react6.useRef(null);
  const lastEmittedViewportRef = import_react6.useRef(null);
  const rafIdRef = import_react6.useRef(null);
  const timeoutIdRef = import_react6.useRef(null);
  const cancelScheduledViewportNotify = import_react6.useCallback(() => {
    if (rafIdRef.current !== null && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(rafIdRef.current);
      rafIdRef.current = null;
    }
    if (timeoutIdRef.current !== null) {
      clearTimeout(timeoutIdRef.current);
      timeoutIdRef.current = null;
    }
  }, []);
  import_react6.useEffect(() => cancelScheduledViewportNotify, [cancelScheduledViewportNotify]);
  import_react6.useEffect(() => {
    if (!onViewportChangeRef.current)
      return;
    const nextChange = {
      firstVisibleKey: currentFirstVisibleKey,
      visibleKeys: currentVisibleKeys,
      pixelOffset: range.firstVisiblePixelOffset
    };
    if (areViewportChangesEqual2(lastEmittedViewportRef.current, nextChange)) {
      pendingViewportRef.current = null;
      return;
    }
    pendingViewportRef.current = nextChange;
    const flush = () => {
      rafIdRef.current = null;
      timeoutIdRef.current = null;
      const pending = pendingViewportRef.current;
      if (!pending || !onViewportChangeRef.current)
        return;
      if (areViewportChangesEqual2(lastEmittedViewportRef.current, pending)) {
        pendingViewportRef.current = null;
        return;
      }
      pendingViewportRef.current = null;
      lastEmittedViewportRef.current = pending;
      onViewportChangeRef.current(pending);
    };
    if (rafIdRef.current !== null || timeoutIdRef.current !== null) {
      return;
    }
    if (typeof requestAnimationFrame === "function") {
      rafIdRef.current = requestAnimationFrame(flush);
    } else {
      timeoutIdRef.current = setTimeout(flush, 16);
    }
  }, [currentFirstVisibleKey, currentVisibleKeys, range.firstVisiblePixelOffset]);
  const handleScroll = import_react6.useCallback((event) => {
    const nextScrollTop = Math.max(0, event.currentTarget.scrollTop);
    if (nextScrollTop === scrollTopRef.current)
      return;
    lastUserScrollDirRef.current = nextScrollTop > scrollTopRef.current ? "down" : "up";
    suppressAutoPaginationRef.current = false;
    pinnedAnchorRef.current = null;
    scrollTopRef.current = nextScrollTop;
    setScrollTop(nextScrollTop);
  }, []);
  const ensureIndexVisible = import_react6.useCallback((index) => {
    const row = Math.floor(index / metrics.columnCount);
    const top = metrics.padding + row * metrics.rowPitch;
    const bottom = top + metrics.tileHeight;
    const currentScroll = scrollTopRef.current;
    const currentViewport = containerSizeRef.current.height;
    const maxScrollTop = Math.max(0, metrics.totalHeight - currentViewport);
    let nextScroll = null;
    if (top < currentScroll) {
      nextScroll = Math.max(0, Math.min(top - metrics.padding, maxScrollTop));
    } else if (bottom > currentScroll + currentViewport) {
      nextScroll = Math.max(0, Math.min(bottom + metrics.padding - currentViewport, maxScrollTop));
    }
    if (nextScroll !== null && nextScroll !== currentScroll) {
      lastUserScrollDirRef.current = nextScroll > currentScroll ? "down" : "up";
      suppressAutoPaginationRef.current = false;
      pinnedAnchorRef.current = null;
      let actualScroll = nextScroll;
      if (scrollContainerRef.current) {
        scrollContainerRef.current.scrollTop = nextScroll;
        actualScroll = Math.max(0, Math.min(scrollContainerRef.current.scrollTop, maxScrollTop));
      }
      scrollTopRef.current = actualScroll;
      setScrollTop(actualScroll);
    }
  }, [metrics.columnCount, metrics.padding, metrics.rowPitch, metrics.tileHeight, metrics.totalHeight]);
  const handleKeyDown = import_react6.useCallback((event) => {
    if (isEditableEventTarget(event.target))
      return;
    if (event.nativeEvent?.isComposing)
      return;
    const currentIndex = selectedKey ? keyToIndex.get(selectedKey) ?? -1 : -1;
    const selectIndex = (nextIndex) => {
      const clamped = Math.max(0, Math.min(items.length - 1, nextIndex));
      const item = items[clamped];
      const key = itemKeys[clamped];
      if (item === undefined || key === undefined)
        return;
      ensureIndexVisible(clamped);
      onSelectKey?.(key, item, clamped);
    };
    if (event.key === "ArrowRight") {
      event.preventDefault();
      if (items.length > 0)
        selectIndex(currentIndex < 0 ? 0 : currentIndex + 1);
      return;
    }
    if (event.key === "ArrowLeft") {
      event.preventDefault();
      if (items.length > 0)
        selectIndex(currentIndex <= 0 ? 0 : currentIndex - 1);
      return;
    }
    if (event.key === "ArrowDown") {
      event.preventDefault();
      if (items.length > 0) {
        selectIndex(currentIndex < 0 ? 0 : currentIndex + metrics.columnCount);
      }
      return;
    }
    if (event.key === "ArrowUp") {
      event.preventDefault();
      if (items.length > 0) {
        selectIndex(currentIndex < 0 ? 0 : currentIndex - metrics.columnCount);
      }
      return;
    }
    if (event.key === "Home") {
      event.preventDefault();
      if (items.length > 0)
        selectIndex(0);
      return;
    }
    if (event.key === "End") {
      event.preventDefault();
      if (items.length > 0)
        selectIndex(items.length - 1);
      return;
    }
    if (event.key === "Enter" && selectedKey && currentIndex >= 0) {
      const item = items[currentIndex];
      if (item !== undefined) {
        event.preventDefault();
        onActivateKey?.(selectedKey, item, currentIndex);
      }
      return;
    }
    onKeyShortcut?.(event, selectedKey ?? null);
  }, [
    ensureIndexVisible,
    itemKeys,
    items,
    keyToIndex,
    metrics.columnCount,
    onActivateKey,
    onKeyShortcut,
    onSelectKey,
    selectedKey
  ]);
  const renderedTiles = [];
  for (let idx = range.startIndex;idx < range.endIndex; idx += 1) {
    const item = items[idx];
    const key = itemKeys[idx];
    if (item === undefined || key === undefined)
      continue;
    const row = Math.floor(idx / metrics.columnCount);
    const col = idx % metrics.columnCount;
    const x = metrics.padding + col * (metrics.tileWidth + metrics.gap);
    const y = metrics.padding + row * metrics.rowPitch;
    const isSelected = selectedKey === key;
    renderedTiles.push(/* @__PURE__ */ jsx_runtime6.jsx("div", {
      role: "option",
      "aria-selected": isSelected,
      tabIndex: isSelected ? 0 : -1,
      "data-row-id": key,
      "data-item-index": idx,
      "data-grid-row": row,
      "data-grid-col": col,
      className: "trove-vgrid-tile",
      style: {
        width: `${metrics.tileWidth}px`,
        height: `${metrics.tileHeight}px`,
        transform: `translate3d(${x}px, ${y}px, 0)`
      },
      onClick: () => onSelectKey?.(key, item, idx),
      onDoubleClick: () => onActivateKey?.(key, item, idx),
      children: renderTile(item, idx, {
        key,
        selected: isSelected,
        width: metrics.tileWidth,
        height: metrics.tileHeight,
        column: col,
        row
      })
    }, key));
  }
  return /* @__PURE__ */ jsx_runtime6.jsx("div", {
    ref: scrollContainerRef,
    role: "listbox",
    "aria-label": ariaLabel,
    tabIndex: 0,
    className: className ? `trove-vgrid ${className}` : "trove-vgrid",
    "data-testid": "virtualized-grid",
    "data-columns": metrics.columnCount,
    "data-tile-width": Math.round(metrics.tileWidth),
    "data-tile-height": Math.round(metrics.tileHeight),
    "data-rendered-tiles": renderedTiles.length,
    onScroll: handleScroll,
    onKeyDown: handleKeyDown,
    children: /* @__PURE__ */ jsx_runtime6.jsx("div", {
      className: "trove-vgrid-spacer",
      "data-testid": "virtualized-grid-spacer",
      style: { height: `${metrics.totalHeight}px` },
      children: renderedTiles
    })
  });
}
// packages/components/src/SplitPaneTree.tsx
var import_react7 = __toESM(require_react(), 1);
// packages/components/src/SidebarNav.tsx
var import_react8 = __toESM(require_react(), 1);
// packages/panels/src/types.ts
var MAX_U64 = 18446744073709551615n;
function normalizePeerId(peerId) {
  if (typeof peerId === "string") {
    return peerId;
  }
  if (typeof peerId === "bigint") {
    if (peerId < 0n || peerId > MAX_U64) {
      throw new RangeError(`peer_id out of u64 range: ${peerId.toString()}`);
    }
    return peerId.toString(10);
  }
  if (!Number.isSafeInteger(peerId) || peerId < 0) {
    throw new RangeError(`Numeric peer_id (${peerId}) is not a non-negative safe integer; pass a decimal string or bigint`);
  }
  return String(peerId);
}
function normalizeItemPeerVersion(entry) {
  return {
    peer_id: normalizePeerId(entry.peer_id),
    counter: entry.counter
  };
}
function normalizeItemVersion(version) {
  if (!version || version.length === 0) {
    return [];
  }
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
    ...query?.where !== undefined ? { where: query.where } : {},
    groups: query?.groups ?? [],
    orders: (query?.orders ?? []).map(normalizeScopedOrder),
    ...query?.group_tz !== undefined ? { group_tz: query.group_tz } : {}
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
// packages/panels/src/format.ts
function generateUuidV7() {
  const bytes = new Uint8Array(16);
  const cryptoObj = typeof globalThis !== "undefined" && "crypto" in globalThis ? globalThis.crypto : undefined;
  if (cryptoObj && typeof cryptoObj.getRandomValues === "function") {
    cryptoObj.getRandomValues(bytes);
  } else {
    for (let i = 0;i < 16; i += 1) {
      bytes[i] = Math.floor(Math.random() * 256) & 255;
    }
  }
  const now = BigInt(Date.now());
  bytes[0] = Number(now >> 40n & 0xffn);
  bytes[1] = Number(now >> 32n & 0xffn);
  bytes[2] = Number(now >> 24n & 0xffn);
  bytes[3] = Number(now >> 16n & 0xffn);
  bytes[4] = Number(now >> 8n & 0xffn);
  bytes[5] = Number(now & 0xffn);
  bytes[6] = (bytes[6] ?? 0) & 15 | 112;
  bytes[8] = (bytes[8] ?? 0) & 63 | 128;
  let hex = "";
  for (let i = 0;i < 16; i += 1) {
    hex += (bytes[i] ?? 0).toString(16).padStart(2, "0");
  }
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}
// packages/panels/src/BatchSummaryCard.tsx
var jsx_runtime7 = __toESM(require_jsx_runtime(), 1);
function resolveDistinctBatchFileCount(batch) {
  return batch.has_authoritative_summary ? Math.max(batch.imported_file_total, batch.imported_file_ids.length) : batch.imported_file_ids.length;
}
function resolveDistinctBatchWorkCount(batch) {
  return batch.has_authoritative_summary ? Math.max(batch.imported_work_total, batch.imported_work_ids.length) : batch.imported_work_ids.length;
}
function batchStatusTone(status) {
  switch (status) {
    case "ready":
      return "success";
    case "results_expired":
    case "missing_mapping":
      return "error";
    case "sync_lag":
    case "unowned":
      return "warning";
    case "loading":
    case "empty":
      return "neutral";
  }
}
function BatchSummaryCard({
  batch,
  onClose,
  onRecheck,
  onLoadMore,
  onOpenBatchWorks,
  canRecheck = true,
  recheckDisabledReason = null,
  canOpenBatchWorks = true,
  openBatchDisabledReason = null,
  openBatchLabel,
  className
}) {
  const distinctFiles = resolveDistinctBatchFileCount(batch);
  const distinctWorks = resolveDistinctBatchWorkCount(batch);
  const resolvedOpenLabel = openBatchLabel ?? `Open ${distinctWorks} imported ${distinctWorks === 1 ? "Work" : "Works"} in library`;
  return /* @__PURE__ */ jsx_runtime7.jsxs("section", {
    className: className ? `trove-batch-summary ${className}` : "trove-batch-summary",
    "aria-label": "View this batch summary",
    "data-testid": "view-this-batch-panel",
    "data-batch-status": batch.status,
    "data-batch-coverage": batch.coverage,
    children: [
      /* @__PURE__ */ jsx_runtime7.jsxs("header", {
        className: "trove-toolbar-group",
        style: { justifyContent: "space-between" },
        children: [
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsxs("strong", {
                children: [
                  "Batch results · ",
                  batch.run_command_id
                ]
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-badge",
                "data-testid": "batch-status-badge",
                "data-tone": batchStatusTone(batch.status),
                children: batch.status
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsx("button", {
            type: "button",
            className: "trove-btn trove-btn-quiet",
            "aria-label": "Close batch summary",
            "data-testid": "batch-close-button",
            onClick: onClose,
            children: "×"
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime7.jsxs("div", {
        className: "trove-batch-counts",
        children: [
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-files-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Imported Files (distinct)"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: distinctFiles
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-works-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Imported Works (distinct)"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: distinctWorks
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-processed-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Processed"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: batch.processed_count
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-confirmed-skips-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Confirmed skipped"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: batch.confirmed_skip_count
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-skipped-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Skipped"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: batch.skipped_count
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-quarantined-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Quarantined"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: batch.quarantined_count
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-failed-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Failed"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: batch.failed_count
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime7.jsxs("div", {
            className: "trove-batch-stat",
            "data-testid": "batch-unchanged-count",
            children: [
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-label",
                children: "Unchanged"
              }),
              /* @__PURE__ */ jsx_runtime7.jsx("span", {
                className: "trove-batch-stat-value",
                children: batch.unchanged_count
              })
            ]
          })
        ]
      }),
      batch.status === "loading" && /* @__PURE__ */ jsx_runtime7.jsx("div", {
        className: "trove-banner",
        "data-tone": "accent",
        role: "status",
        "data-testid": "batch-loading-notice",
        children: /* @__PURE__ */ jsx_runtime7.jsx("span", {
          children: "Loading batch receipt records…"
        })
      }),
      batch.status === "sync_lag" && /* @__PURE__ */ jsx_runtime7.jsxs("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "batch-sync-lag-notice",
        children: [
          /* @__PURE__ */ jsx_runtime7.jsxs("span", {
            children: [
              "SyncLag: ",
              batch.sync_lag_file_ids.length,
              " imported file(s) have not arrived in your local replica yet. Task completion and local visibility are tracked separately."
            ]
          }),
          onRecheck && /* @__PURE__ */ jsx_runtime7.jsx(CapabilityButton, {
            allowed: canRecheck,
            disabledReason: recheckDisabledReason ?? "Rechecking local batch sync is unavailable",
            "data-testid": "batch-recheck-sync-button",
            onClick: onRecheck,
            children: "Recheck local sync"
          })
        ]
      }),
      batch.status === "results_expired" && /* @__PURE__ */ jsx_runtime7.jsx("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        "data-testid": "batch-results-expired-notice",
        children: /* @__PURE__ */ jsx_runtime7.jsxs("span", {
          children: [
            "ResultsExpired (",
            batch.coverage,
            "): Receipt records for this job are no longer retained on the execution node. Trove will not guess batch members from recent import dates."
          ]
        })
      }),
      batch.status === "unowned" && /* @__PURE__ */ jsx_runtime7.jsxs("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "batch-unowned-notice",
        children: [
          /* @__PURE__ */ jsx_runtime7.jsxs("span", {
            children: [
              "Unowned: ",
              batch.unowned_file_ids.length,
              " projected file(s) are visible locally but not yet linked to any Work."
            ]
          }),
          onRecheck && /* @__PURE__ */ jsx_runtime7.jsx(CapabilityButton, {
            allowed: canRecheck,
            disabledReason: recheckDisabledReason ?? "Rechecking batch Work bindings is unavailable",
            "data-testid": "batch-recheck-unowned-button",
            onClick: onRecheck,
            children: "Recheck Works"
          })
        ]
      }),
      batch.status === "missing_mapping" && /* @__PURE__ */ jsx_runtime7.jsx("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        "data-testid": "batch-missing-mapping-notice",
        children: /* @__PURE__ */ jsx_runtime7.jsxs("span", {
          children: [
            "MissingMapping: ",
            batch.missing_mapping_targets.length,
            " target(s) succeeded without a durable file mapping."
          ]
        })
      }),
      batch.status === "empty" && /* @__PURE__ */ jsx_runtime7.jsx("div", {
        className: "trove-disabled-reason",
        "data-testid": "batch-empty-notice",
        children: "No new or updated projected files were imported in this batch."
      }),
      /* @__PURE__ */ jsx_runtime7.jsxs("div", {
        className: "trove-toolbar-group",
        children: [
          batch.status === "ready" && onOpenBatchWorks && /* @__PURE__ */ jsx_runtime7.jsx(CapabilityButton, {
            allowed: canOpenBatchWorks,
            disabledReason: openBatchDisabledReason ?? "Opening batch in library is unavailable",
            variant: "primary",
            "data-testid": "batch-open-works-button",
            onClick: () => onOpenBatchWorks(batch.imported_work_ids, batch.imported_file_ids, batch),
            children: resolvedOpenLabel
          }),
          batch.has_more && onLoadMore && /* @__PURE__ */ jsx_runtime7.jsx("button", {
            type: "button",
            className: "trove-btn",
            "data-testid": "batch-load-more-button",
            onClick: onLoadMore,
            children: "Load more results"
          })
        ]
      })
    ]
  });
}
// packages/panels/src/ViewBrowserPanel.tsx
var import_react10 = __toESM(require_react(), 1);

// packages/panels/src/useSnapshotInput.ts
var import_react9 = __toESM(require_react(), 1);
var NOOP_UNSUBSCRIBE = () => {};
var NOOP_SUBSCRIBE = () => NOOP_UNSUBSCRIBE;
function useSnapshotInput(input) {
  const store = input.store;
  const snapshot = input.snapshot;
  const adapter = import_react9.useMemo(() => store ?? {
    getSnapshot: () => snapshot,
    getServerSnapshot: () => snapshot,
    subscribe: NOOP_SUBSCRIBE
  }, [store, snapshot]);
  return useSnapshotStore(adapter);
}

// packages/panels/src/ViewBrowserPanel.tsx
var jsx_runtime8 = __toESM(require_jsx_runtime(), 1);
var READ_NAV_ACTION_KEYS = new Set([
  "item.open",
  "item.preview",
  "item.inspect",
  "work.open",
  "work.preview",
  "work.inspect",
  "media.open",
  "media.preview",
  "view.open",
  "view.refresh",
  "job.viewResults",
  "subscription.viewRuns"
]);
var TITLE_FIELD_KEYS = new Set(["work.title", "file.title", "dir.name"]);
function formatFieldDisplayValue(value) {
  switch (value.kind) {
    case "text":
      return value.value;
    case "integer":
      return String(value.value);
    case "boolean":
      return value.value ? "Yes" : "No";
    case "timestamp_ms": {
      if (!Number.isFinite(value.value))
        return "—";
      return new Date(value.value).toISOString().slice(0, 10);
    }
    case "duration_ms": {
      const totalSec = Math.max(0, Math.floor(value.value / 1000));
      const mins = Math.floor(totalSec / 60);
      const secs = totalSec % 60;
      return `${mins}:${String(secs).padStart(2, "0")}`;
    }
    case "string_list":
      return (value.values ?? []).join(", ");
    case "rating100":
      return describeRating100(value.value).label;
    case "progress":
      return value.stale ? `${value.label} (stale)` : value.percent !== null ? `${value.label} (${Math.floor(value.percent)}%)` : value.label;
    case "empty":
      return "—";
    case "unauthorized":
      return "Unauthorized";
    case "loading":
      return "Loading…";
    case "stale":
      return "Stale";
    case "failed":
      return value.message;
  }
}
function formatRowField(field) {
  return formatFieldDisplayValue(field.value);
}
var LAYOUT_LABELS = {
  list: "List",
  gallery: "Gallery",
  column: "Column"
};
function buildVirtualSections(renderedGroups, sections, rows) {
  if (renderedGroups && renderedGroups.length > 0) {
    const result = [];
    for (const group of renderedGroups) {
      for (const ancestor of group.ancestor_headers ?? []) {
        result.push({
          id: ancestor.section_id,
          title: ancestor.label,
          startIndex: group.flat_row_offset,
          count: 0,
          level: ancestor.level,
          continuedFromPrevious: ancestor.continued_from_previous,
          totalItems: ancestor.total_items
        });
      }
      if (group.header) {
        result.push({
          id: group.header.section_id,
          title: group.header.label,
          startIndex: group.flat_row_offset,
          count: group.row_count,
          level: group.header.level,
          continuedFromPrevious: group.header.continued_from_previous,
          totalItems: group.header.total_items
        });
      }
    }
    return result;
  }
  if (sections.length === 0)
    return [];
  return sections.map((section) => ({
    id: section.section_id,
    title: section.label,
    startIndex: 0,
    count: Math.min(section.total_items, rows.length),
    level: section.level,
    continuedFromPrevious: section.continued_from_previous,
    totalItems: section.total_items
  }));
}
function formatRandomRuleLabel(rule) {
  const scopeLabel = rule.scope.length === 0 ? "Top-Level Order" : rule.scope.join(" / ");
  return `${scopeLabel} (Layer ${rule.order_index + 1} · ${rule.seed_fingerprint.slice(0, 8)})`;
}
function isWriteActionKey(actionKey) {
  return !READ_NAV_ACTION_KEYS.has(actionKey);
}
function ViewBrowserPanel(props) {
  const {
    onIntent,
    onRateRow,
    onClearRowRating,
    onOpenMedia,
    onRunRowAction,
    onSortColumn,
    sortField,
    sortDirection,
    onOpenViewEditor,
    onReRandomize,
    onReRandomizeRule,
    onViewportAnchorChange,
    onVisibleRangeChange,
    restoreAnchor,
    conflictMessage,
    onReloadDefinition,
    presentationFields,
    galleryTileWidth: controlledTileWidth,
    onGalleryTileWidthChange,
    rowHeight = 40,
    estimatedViewportHeight = 480,
    canRate,
    rateDisabledReason,
    canEditView,
    editDisabledReason,
    searchDebounceMs = 250,
    renderRowThumbnail,
    createCommandId = generateUuidV7,
    className
  } = props;
  const snapshot = useSnapshotInput(props);
  const [draftQuery, setDraftQuery] = import_react10.useState(snapshot.search.query_text);
  const [uncontrolledTileWidth, setUncontrolledTileWidth] = import_react10.useState(180);
  const [randomMenuOpen, setRandomMenuOpen] = import_react10.useState(false);
  const [openStarPickerKey, setOpenStarPickerKey] = import_react10.useState(null);
  const searchInputRef = import_react10.useRef(null);
  const isComposingRef = import_react10.useRef(false);
  const debounceTimerRef = import_react10.useRef(null);
  const pageDedupRef = import_react10.useRef({
    next: null,
    prev: null
  });
  const columnPageDedupRef = import_react10.useRef(new Map);
  const effectiveTileWidth = controlledTileWidth ?? uncontrolledTileWidth;
  import_react10.useEffect(() => {
    if (!isComposingRef.current) {
      setDraftQuery(snapshot.search.query_text);
    }
  }, [snapshot.search.query_text, snapshot.search.is_active]);
  import_react10.useEffect(() => {
    if (snapshot.search.input_expanded && searchInputRef.current) {
      if (typeof document === "undefined" || document.activeElement !== searchInputRef.current) {
        searchInputRef.current.focus?.();
      }
    }
  }, [snapshot.search.input_expanded]);
  import_react10.useEffect(() => {
    setRandomMenuOpen(false);
    setOpenStarPickerKey(null);
  }, [snapshot.view_id, snapshot.generation]);
  const clearPendingDebounce = import_react10.useCallback(() => {
    if (debounceTimerRef.current !== null) {
      clearTimeout(debounceTimerRef.current);
      debounceTimerRef.current = null;
    }
  }, []);
  import_react10.useEffect(() => clearPendingDebounce, [clearPendingDebounce]);
  const dispatchSearchNow = import_react10.useCallback((text) => {
    clearPendingDebounce();
    onIntent({ kind: "update_search_text", text });
    onIntent({ kind: "submit_search" });
  }, [clearPendingDebounce, onIntent]);
  const scheduleSearch = import_react10.useCallback((text) => {
    clearPendingDebounce();
    debounceTimerRef.current = setTimeout(() => {
      debounceTimerRef.current = null;
      onIntent({ kind: "update_search_text", text });
      onIntent({ kind: "submit_search" });
    }, searchDebounceMs);
  }, [clearPendingDebounce, onIntent, searchDebounceMs]);
  const handleSearchChange = (nextText, nativeComposing) => {
    setDraftQuery(nextText);
    if (isComposingRef.current || nativeComposing) {
      return;
    }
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
    if (isComposingRef.current || event.nativeEvent?.isComposing) {
      return;
    }
    if (event.key === "Enter") {
      event.preventDefault();
      dispatchSearchNow(draftQuery);
    } else if (event.key === "Escape") {
      event.preventDefault();
      clearPendingDebounce();
      onIntent({ kind: "exit_search" });
    }
  };
  const readOnlyCeiling = Boolean(snapshot.read_only_ceiling);
  const effectiveCanRate = !readOnlyCeiling && (canRate ?? true) && snapshot.capabilities.can_rate;
  const effectiveCanEdit = !readOnlyCeiling && (canEditView ?? true) && snapshot.capabilities.can_edit_view;
  const effectiveCanReRandomize = !readOnlyCeiling && snapshot.capabilities.can_rerandomize;
  const snapshotRows = snapshot.rows ?? [];
  const snapshotSections = snapshot.sections ?? [];
  const supportedLayouts = snapshot.capabilities.supported_layouts ?? [];
  const visibleColumns = snapshot.list_columns?.visible_columns ?? [];
  const randomOrderRules = snapshot.random_order_rules ?? [];
  import_react10.useEffect(() => {
    if (!effectiveCanReRandomize || randomOrderRules.length <= 1) {
      setRandomMenuOpen(false);
    }
  }, [effectiveCanReRandomize, randomOrderRules.length]);
  import_react10.useEffect(() => {
    if (readOnlyCeiling || !effectiveCanRate) {
      setOpenStarPickerKey(null);
    }
  }, [effectiveCanRate, readOnlyCeiling]);
  const effectiveSortField = sortField !== undefined ? sortField : snapshot.active_sort_field ?? null;
  const effectiveSortDirection = sortDirection !== undefined ? sortDirection : snapshot.active_sort_direction ?? null;
  const presentationFieldKeys = import_react10.useMemo(() => {
    const keys = new Set;
    if (presentationFields && presentationFields.length > 0) {
      for (const field of presentationFields) {
        keys.add(field.key);
      }
    } else if (visibleColumns.length > 0) {
      for (const col of visibleColumns) {
        keys.add(col.field_key);
      }
    }
    return keys;
  }, [presentationFields, visibleColumns]);
  const allowsWorkSource = import_react10.useMemo(() => {
    if (presentationFieldKeys.size > 0) {
      return presentationFieldKeys.has("work.source") || presentationFieldKeys.has("work.sourceProvider");
    }
    return snapshot.source_kind !== "works";
  }, [presentationFieldKeys, snapshot.source_kind]);
  const { rowsById, rowIndexById } = import_react10.useMemo(() => {
    const byId = new Map;
    const indexById = new Map;
    for (let i = 0;i < snapshotRows.length; i += 1) {
      const row = snapshotRows[i];
      if (!row)
        continue;
      byId.set(row.row_id, row);
      indexById.set(row.row_id, i);
    }
    return { rowsById: byId, rowIndexById: indexById };
  }, [snapshotRows]);
  const virtualSections = import_react10.useMemo(() => buildVirtualSections(snapshot.rendered_groups, snapshotSections, snapshotRows), [snapshot.rendered_groups, snapshotRows, snapshotSections]);
  const headerColumns = import_react10.useMemo(() => visibleColumns.map((col) => ({
    fieldKey: col.field_key,
    label: col.label,
    width: col.width,
    minWidth: col.min_width,
    sortable: col.sortable
  })), [visibleColumns]);
  const effectiveRestoreAnchor = import_react10.useMemo(() => {
    if (restoreAnchor !== undefined)
      return restoreAnchor;
    if (snapshot.viewport_anchor?.first_visible_row_id) {
      return {
        key: snapshot.viewport_anchor.first_visible_row_id,
        pixelOffset: snapshot.viewport_anchor.pixel_offset,
        token: `${snapshot.generation}:${snapshot.revision}:${snapshot.viewport_anchor.first_visible_row_id}`
      };
    }
    return null;
  }, [restoreAnchor, snapshot.generation, snapshot.revision, snapshot.viewport_anchor]);
  const firstRowKey = snapshotRows[0]?.row_id ?? "";
  const lastRowKey = snapshotRows[snapshotRows.length - 1]?.row_id ?? "";
  const handleReachEnd = import_react10.useCallback(() => {
    if (!snapshot.has_next || snapshot.phase.phase === "loading")
      return;
    const token = `${snapshot.generation}:next:${firstRowKey}:${lastRowKey}`;
    if (pageDedupRef.current.next === token)
      return;
    pageDedupRef.current.next = token;
    onIntent({ kind: "request_page", direction: { direction: "next" } });
  }, [firstRowKey, lastRowKey, onIntent, snapshot.generation, snapshot.has_next, snapshot.phase.phase]);
  const handleReachStart = import_react10.useCallback(() => {
    if (!snapshot.has_previous || snapshot.phase.phase === "loading")
      return;
    const token = `${snapshot.generation}:prev:${firstRowKey}:${lastRowKey}`;
    if (pageDedupRef.current.prev === token)
      return;
    pageDedupRef.current.prev = token;
    onIntent({ kind: "request_page", direction: { direction: "prev" } });
  }, [firstRowKey, lastRowKey, onIntent, snapshot.generation, snapshot.has_previous, snapshot.phase.phase]);
  const handleColumnReachBoundary = import_react10.useCallback((col, direction) => {
    if (col.loading)
      return;
    if (direction === "next" && !col.has_more)
      return;
    if (direction === "prev" && !col.has_prev)
      return;
    const colRows = col.rows ?? [];
    const firstKey = colRows[0]?.row_id ?? "";
    const lastKey = colRows[colRows.length - 1]?.row_id ?? "";
    const mapKey = `${col.column_index}:${direction}`;
    const token = `${col.generation}:${direction}:${firstKey}:${lastKey}`;
    if (columnPageDedupRef.current.get(mapKey) === token)
      return;
    columnPageDedupRef.current.set(mapKey, token);
    if (direction === "next") {
      onIntent({ kind: "column_request_page", column_index: col.column_index });
    } else {
      onIntent({ kind: "column_request_prev_page", column_index: col.column_index });
    }
  }, [onIntent]);
  const handleViewportChange = import_react10.useCallback((change) => {
    if (onVisibleRangeChange && change.visibleKeys.length > 0) {
      let minIdx = Number.POSITIVE_INFINITY;
      let maxIdx = -1;
      for (const key of change.visibleKeys) {
        const idx = rowIndexById.get(key);
        if (idx !== undefined) {
          if (idx < minIdx)
            minIdx = idx;
          if (idx > maxIdx)
            maxIdx = idx;
        }
      }
      if (maxIdx >= minIdx && Number.isFinite(minIdx)) {
        onVisibleRangeChange(minIdx, maxIdx + 1);
      }
    }
    if (!onViewportAnchorChange || !change.firstVisibleKey)
      return;
    onViewportAnchorChange({
      first_visible_row_id: change.firstVisibleKey,
      pixel_offset: change.pixelOffset,
      visible_row_ids: change.visibleKeys
    });
  }, [onViewportAnchorChange, onVisibleRangeChange, rowIndexById]);
  const activateRow = import_react10.useCallback((rowId, fallbackRow) => {
    const row = rowsById.get(rowId) ?? fallbackRow;
    if (row?.binding?.is_directory) {
      return;
    }
    if (row && onOpenMedia) {
      onOpenMedia(row);
    } else {
      onIntent({ kind: "open_media", row_id: rowId, member_index: null });
    }
  }, [onIntent, onOpenMedia, rowsById]);
  const handleListShortcut = import_react10.useCallback((event, selectedRowId) => {
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "f") {
      if (snapshot.capabilities.can_search) {
        event.preventDefault();
        onIntent({ kind: "enter_search" });
      }
      return;
    }
    if (event.metaKey || event.ctrlKey || event.altKey)
      return;
    if (!selectedRowId || !effectiveCanRate)
      return;
    const row = rowsById.get(selectedRowId);
    if (!row)
      return;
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
  const handleContainerKeyDown = import_react10.useCallback((event) => {
    if (isEditableEventTarget(event.target))
      return;
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "f") {
      if (snapshot.capabilities.can_search) {
        event.preventDefault();
        onIntent({ kind: "enter_search" });
      }
    }
  }, [onIntent, snapshot.capabilities.can_search]);
  const triggerReRandomizeRule = import_react10.useCallback((rule) => {
    setRandomMenuOpen(false);
    if (!effectiveCanReRandomize)
      return;
    if (onReRandomizeRule) {
      onReRandomizeRule(rule.rule_key, snapshot.definition_version ?? null);
    } else {
      onIntent({
        kind: "re_randomize_rule",
        command_id: createCommandId(),
        rule_key: rule.rule_key,
        scope: rule.scope,
        order_index: rule.order_index,
        expected_version: snapshot.definition_version ?? null
      });
    }
  }, [
    createCommandId,
    effectiveCanReRandomize,
    onIntent,
    onReRandomizeRule,
    snapshot.definition_version
  ]);
  const handleReRandomizeButtonClick = import_react10.useCallback(() => {
    if (!effectiveCanReRandomize) {
      setRandomMenuOpen(false);
      return;
    }
    if (randomOrderRules.length > 1) {
      setRandomMenuOpen((open) => !open);
      return;
    }
    if (randomOrderRules.length === 1) {
      const onlyRule = randomOrderRules[0];
      if (onReRandomizeRule) {
        onReRandomizeRule(onlyRule.rule_key, snapshot.definition_version ?? null);
      } else if (onReRandomize) {
        onReRandomize();
      } else {
        triggerReRandomizeRule(onlyRule);
      }
      return;
    }
    onReRandomize?.();
  }, [
    effectiveCanReRandomize,
    onReRandomize,
    onReRandomizeRule,
    randomOrderRules,
    snapshot.definition_version,
    triggerReRandomizeRule
  ]);
  const filterVisibleRowFields = import_react10.useCallback((row) => {
    const fields = row.fields ?? [];
    if (fields.length === 0)
      return [];
    if (presentationFieldKeys.size === 0) {
      if (snapshot.source_kind === "works" && !allowsWorkSource) {
        return fields.filter((f) => f.key !== "work.source" && f.key !== "work.sourceProvider");
      }
      return fields;
    }
    return fields.filter((field) => presentationFieldKeys.has(field.key) && !TITLE_FIELD_KEYS.has(field.key));
  }, [allowsWorkSource, presentationFieldKeys, snapshot.source_kind]);
  const shouldShowSubtitle = import_react10.useCallback((row) => {
    if (!row.subtitle)
      return false;
    if (snapshot.source_kind === "works" && !allowsWorkSource) {
      return false;
    }
    return true;
  }, [allowsWorkSource, snapshot.source_kind]);
  const renderRowActions = import_react10.useCallback((row) => {
    const actions = row.available_actions ?? [];
    if (actions.length === 0)
      return null;
    return /* @__PURE__ */ jsx_runtime8.jsx("div", {
      className: "trove-toolbar-group",
      onClick: (e) => e.stopPropagation(),
      onDoubleClick: (e) => e.stopPropagation(),
      children: actions.map((action) => {
        const isRatingAction = action.key === "work.rate" || action.key === "work.clearRating" || action.key === "work.clear_rating";
        const blockedByReadOnly = readOnlyCeiling && isWriteActionKey(action.key);
        const blockedByRateCap = isRatingAction && !effectiveCanRate;
        const allowed = action.enabled && !blockedByReadOnly && !blockedByRateCap;
        const disabledReason = action.disabled_reason ?? (blockedByReadOnly ? "Read-only ceiling active" : blockedByRateCap ? rateDisabledReason ?? "Rating is disabled for this view" : "Action unavailable");
        const requiresStarsInput = action.input === "stars" || action.key === "work.rate" && (action.input === undefined || action.input === null);
        const pickerKey = `${row.row_id}::${action.key}`;
        const pickerOpen = requiresStarsInput && openStarPickerKey === pickerKey && allowed;
        if (requiresStarsInput) {
          return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
            className: "trove-dropdown-anchor",
            children: [
              /* @__PURE__ */ jsx_runtime8.jsx(CapabilityButton, {
                allowed,
                disabledReason,
                "aria-haspopup": "menu",
                "aria-expanded": pickerOpen,
                "data-testid": `row-action-${row.row_id}-${action.key}`,
                "data-row-action": action.key,
                onClick: () => {
                  if (!allowed)
                    return;
                  setOpenStarPickerKey((prev) => prev === pickerKey ? null : pickerKey);
                },
                children: action.key
              }),
              pickerOpen && /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                role: "group",
                "aria-label": `Rate ${row.title}`,
                className: "trove-dropdown-menu trove-toolbar-group",
                "data-testid": `row-action-stars-${row.row_id}-${action.key}`,
                children: [
                  [1, 2, 3, 4, 5].map((stars) => /* @__PURE__ */ jsx_runtime8.jsxs("button", {
                    type: "button",
                    className: "trove-btn trove-btn-quiet",
                    "data-testid": `row-action-star-${row.row_id}-${stars}`,
                    onClick: () => {
                      setOpenStarPickerKey(null);
                      if (!allowed)
                        return;
                      onRunRowAction?.(row, action, { kind: "stars", stars });
                    },
                    children: [
                      stars,
                      "★"
                    ]
                  }, stars)),
                  /* @__PURE__ */ jsx_runtime8.jsx("button", {
                    type: "button",
                    className: "trove-btn trove-btn-quiet",
                    "data-testid": `row-action-star-${row.row_id}-clear`,
                    onClick: () => {
                      setOpenStarPickerKey(null);
                      if (!allowed)
                        return;
                      onRunRowAction?.(row, action, { kind: "clear" });
                    },
                    children: "Clear"
                  })
                ]
              })
            ]
          }, action.key);
        }
        return /* @__PURE__ */ jsx_runtime8.jsx(CapabilityButton, {
          allowed,
          disabledReason,
          "data-testid": `row-action-${row.row_id}-${action.key}`,
          "data-row-action": action.key,
          onClick: () => {
            if (!allowed)
              return;
            if (action.key === "work.clearRating" || action.key === "work.clear_rating") {
              onRunRowAction?.(row, action, { kind: "clear" });
            } else {
              onRunRowAction?.(row, action);
            }
          },
          children: action.key
        }, action.key);
      })
    });
  }, [effectiveCanRate, onRunRowAction, openStarPickerKey, rateDisabledReason, readOnlyCeiling]);
  const effectiveConflictMessage = import_react10.useMemo(() => {
    if (conflictMessage)
      return conflictMessage;
    const err = snapshot.last_refresh_error;
    if (err && (err.code === "conflict" || err.code === "version_changed")) {
      return err.message;
    }
    return null;
  }, [conflictMessage, snapshot.last_refresh_error]);
  const showReRandomizeControl = Boolean(onReRandomize) || Boolean(onReRandomizeRule) || snapshot.capabilities.can_rerandomize && randomOrderRules.length > 0;
  const renderRefreshNotice = () => {
    const notice = snapshot.refresh_notice;
    if (!notice)
      return null;
    let message = "View update available";
    if (notice.notice === "new_items_available") {
      message = "New items are available in this library.";
    } else if (notice.notice === "definition_updated") {
      message = "View definition was updated.";
    } else if (notice.notice === "seed_updated") {
      const scope = notice.scope ?? [];
      message = `Random order seed updated for scope [${scope.join(", ") || "root"}].`;
    } else if (notice.notice === "cursor_invalidated") {
      message = "Pagination cursor changed; refresh to relocate from your anchor.";
    }
    return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
      className: "trove-banner",
      "data-tone": "accent",
      role: "status",
      "data-testid": "refresh-notice",
      children: [
        /* @__PURE__ */ jsx_runtime8.jsx("span", {
          children: message
        }),
        /* @__PURE__ */ jsx_runtime8.jsx("button", {
          type: "button",
          className: "trove-btn",
          onClick: () => onIntent({ kind: "apply_refresh" }),
          children: "Refresh"
        })
      ]
    });
  };
  const renderSectionHeader = import_react10.useCallback((section) => {
    const level = section.level ?? 0;
    return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
      className: "trove-section-header",
      "data-testid": `view-section-${section.id}`,
      "data-section-level": level,
      style: level > 0 ? { paddingLeft: `${10 + level * 14}px` } : undefined,
      children: [
        /* @__PURE__ */ jsx_runtime8.jsxs("span", {
          children: [
            section.title,
            section.continuedFromPrevious ? " (continued)" : ""
          ]
        }),
        /* @__PURE__ */ jsx_runtime8.jsx("span", {
          children: section.totalItems ?? section.count
        })
      ]
    });
  }, []);
  const renderPhaseBody = () => {
    const { phase, search, layout } = snapshot;
    const rows = snapshotRows;
    if (phase.phase === "index_preparing" || search.is_active && search.readiness === "preparing") {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "index_preparing"
      });
    }
    if ((phase.phase === "index_catching_up" || search.is_active && search.readiness === "catching_up") && rows.length === 0) {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "index_catching_up"
      });
    }
    if (phase.phase === "disconnected") {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "disconnected",
        action: /* @__PURE__ */ jsx_runtime8.jsx("button", {
          type: "button",
          className: "trove-btn",
          onClick: () => onIntent({ kind: "apply_refresh" }),
          children: "Retry"
        })
      });
    }
    if (phase.phase === "permission_denied") {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "permission_denied"
      });
    }
    if (phase.phase === "stale") {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "stale",
        action: /* @__PURE__ */ jsx_runtime8.jsx("button", {
          type: "button",
          className: "trove-btn",
          onClick: () => onIntent({ kind: "apply_refresh" }),
          children: "Reload view"
        })
      });
    }
    if (phase.phase === "error") {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "error",
        description: phase.error.message,
        errorId: phase.error.error_id ?? null,
        action: phase.error.retryable ? /* @__PURE__ */ jsx_runtime8.jsx("button", {
          type: "button",
          className: "trove-btn",
          onClick: () => onIntent({ kind: "apply_refresh" }),
          children: "Retry"
        }) : undefined
      });
    }
    if (phase.phase === "loading" && rows.length === 0) {
      return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
        role: "status",
        className: "trove-empty-state",
        "data-testid": "view-loading",
        children: [
          "Loading ",
          snapshot.title,
          "…"
        ]
      });
    }
    if (layout === "column") {
      const nav = snapshot.column_navigator ?? null;
      const showSearchProjection = search.is_active && (!nav || nav.columns.length === 0 || rows.length > 0 && nav.columns.every((c) => c.rows.length === 0));
      if (showSearchProjection) {
        const restorePath = search.restore_context?.path ?? [];
        return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
          "data-testid": "view-column-layout",
          className: "trove-column-layout",
          children: [
            /* @__PURE__ */ jsx_runtime8.jsxs("div", {
              className: "trove-banner",
              "data-tone": "accent",
              "data-testid": "column-search-projection",
              children: [
                /* @__PURE__ */ jsx_runtime8.jsxs("span", {
                  children: [
                    "Search results in column view (",
                    rows.length,
                    ")",
                    restorePath.length > 0 ? ` · Press Esc to restore ${restorePath.join(" / ")}` : ""
                  ]
                }),
                /* @__PURE__ */ jsx_runtime8.jsx("button", {
                  type: "button",
                  className: "trove-btn trove-btn-quiet",
                  "data-testid": "column-search-exit-button",
                  onClick: () => onIntent({ kind: "exit_search" }),
                  children: "Restore columns (Esc)"
                })
              ]
            }),
            rows.length === 0 ? /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
              kind: "empty"
            }) : /* @__PURE__ */ jsx_runtime8.jsx("div", {
              className: "trove-column-browser",
              children: /* @__PURE__ */ jsx_runtime8.jsxs("section", {
                className: "trove-column-pane",
                "aria-label": "Search results column",
                children: [
                  /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                    className: "trove-section-header",
                    children: [
                      /* @__PURE__ */ jsx_runtime8.jsxs("span", {
                        children: [
                          "Search: ",
                          search.query_text || "…"
                        ]
                      }),
                      /* @__PURE__ */ jsx_runtime8.jsx("span", {
                        children: rows.length
                      })
                    ]
                  }),
                  /* @__PURE__ */ jsx_runtime8.jsx(VirtualizedList, {
                    items: rows,
                    getItemKey: (row) => row.row_id,
                    rowHeight,
                    estimatedViewportHeight,
                    generation: snapshot.generation,
                    hasNext: snapshot.has_next,
                    hasPrevious: snapshot.has_previous,
                    loading: phase.phase === "loading",
                    onReachEnd: handleReachEnd,
                    onReachStart: handleReachStart,
                    selectedKey: snapshot.selection ?? null,
                    onSelectKey: (rowId) => onIntent({ kind: "select", row_id: rowId }),
                    onActivateKey: (rowId, row) => activateRow(rowId, row),
                    onKeyShortcut: handleListShortcut,
                    ariaLabel: "Search results column",
                    renderItem: (row) => /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                      className: "trove-row-main",
                      children: [
                        /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                          className: "trove-row-title-block",
                          children: [
                            /* @__PURE__ */ jsx_runtime8.jsx("span", {
                              className: "trove-row-title",
                              children: row.title
                            }),
                            shouldShowSubtitle(row) && /* @__PURE__ */ jsx_runtime8.jsx("span", {
                              className: "trove-row-subtitle",
                              children: row.subtitle
                            })
                          ]
                        }),
                        renderRowActions(row)
                      ]
                    })
                  })
                ]
              })
            })
          ]
        });
      }
      if (nav) {
        const navColumns = nav.columns ?? [];
        const collapsedAncestors = nav.breadcrumb_collapsed_ancestors ?? [];
        const visibleColumnIndices = nav.visible_column_indices ?? [];
        return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
          "data-testid": "view-column-layout",
          className: "trove-column-layout",
          children: [
            /* @__PURE__ */ jsx_runtime8.jsxs("div", {
              className: "trove-toolbar-group",
              style: { marginBottom: "8px" },
              children: [
                /* @__PURE__ */ jsx_runtime8.jsx("button", {
                  type: "button",
                  className: "trove-btn",
                  disabled: navColumns.length <= 1 && !nav.inspector_file,
                  "data-testid": "column-back-button",
                  onClick: () => onIntent({ kind: "column_back" }),
                  children: "Back"
                }),
                collapsedAncestors.length > 0 && /* @__PURE__ */ jsx_runtime8.jsx("span", {
                  className: "trove-disabled-reason",
                  "data-testid": "column-breadcrumbs",
                  children: collapsedAncestors.join(" / ")
                }),
                search.is_active && /* @__PURE__ */ jsx_runtime8.jsxs("span", {
                  className: "trove-badge",
                  "data-tone": "accent",
                  "data-testid": "column-search-active-badge",
                  children: [
                    "Searching: ",
                    search.query_text
                  ]
                })
              ]
            }),
            /* @__PURE__ */ jsx_runtime8.jsxs("div", {
              className: "trove-column-browser",
              children: [
                visibleColumnIndices.map((colIdx) => {
                  const col = navColumns[colIdx];
                  if (!col)
                    return null;
                  const colRows = col.rows ?? [];
                  return /* @__PURE__ */ jsx_runtime8.jsxs("section", {
                    className: "trove-column-pane",
                    "aria-label": col.title,
                    "data-testid": `column-pane-${col.column_index}`,
                    "data-window-start-index": col.window_start_index ?? 0,
                    "data-resident-pages": col.resident_page_count ?? 1,
                    children: [
                      /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                        className: "trove-section-header",
                        children: [
                          /* @__PURE__ */ jsx_runtime8.jsx("span", {
                            children: col.title
                          }),
                          /* @__PURE__ */ jsx_runtime8.jsx("span", {
                            children: col.loading ? "…" : colRows.length
                          })
                        ]
                      }),
                      col.has_prev && /* @__PURE__ */ jsx_runtime8.jsx("button", {
                        type: "button",
                        className: "trove-btn trove-btn-quiet",
                        "data-testid": `column-page-prev-${col.column_index}`,
                        disabled: col.loading,
                        onClick: () => onIntent({
                          kind: "column_request_prev_page",
                          column_index: col.column_index
                        }),
                        children: "Load previous"
                      }),
                      /* @__PURE__ */ jsx_runtime8.jsx(VirtualizedList, {
                        items: colRows,
                        getItemKey: (row) => row.row_id,
                        rowHeight,
                        estimatedViewportHeight: Math.min(estimatedViewportHeight, 360),
                        generation: `${col.column_index}:${col.generation}`,
                        hasNext: col.has_more,
                        hasPrevious: Boolean(col.has_prev),
                        loading: col.loading,
                        onReachEnd: () => handleColumnReachBoundary(col, "next"),
                        onReachStart: () => handleColumnReachBoundary(col, "prev"),
                        selectedKey: col.selection ?? null,
                        onSelectKey: (rowId) => onIntent({
                          kind: "column_select_entry",
                          column_index: col.column_index,
                          row_id: rowId
                        }),
                        onActivateKey: (rowId, row) => {
                          if (row.binding?.is_directory) {
                            onIntent({
                              kind: "column_select_entry",
                              column_index: col.column_index,
                              row_id: rowId
                            });
                          } else {
                            activateRow(rowId, row);
                          }
                        },
                        ariaLabel: `${col.title} entries`,
                        className: "trove-column-vlist",
                        renderItem: (row) => {
                          const isDir = Boolean(row.binding?.is_directory);
                          return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                            className: "trove-row-main",
                            children: [
                              /* @__PURE__ */ jsx_runtime8.jsx("span", {
                                className: "trove-row-title",
                                children: row.title
                              }),
                              isDir && /* @__PURE__ */ jsx_runtime8.jsx("span", {
                                className: "trove-disabled-reason",
                                "aria-hidden": "true",
                                children: "›"
                              })
                            ]
                          });
                        }
                      }),
                      col.has_more && /* @__PURE__ */ jsx_runtime8.jsx("button", {
                        type: "button",
                        className: "trove-btn trove-btn-quiet",
                        "data-testid": `column-page-next-${col.column_index}`,
                        disabled: col.loading,
                        onClick: () => onIntent({
                          kind: "column_request_page",
                          column_index: col.column_index
                        }),
                        children: "Load more"
                      })
                    ]
                  }, `${col.column_index}-${col.title}`);
                }),
                nav.inspector_file && /* @__PURE__ */ jsx_runtime8.jsxs("aside", {
                  className: "trove-column-pane",
                  "aria-label": "Selected file preview",
                  "data-testid": "column-inspector-file",
                  children: [
                    /* @__PURE__ */ jsx_runtime8.jsx("div", {
                      className: "trove-section-header",
                      children: /* @__PURE__ */ jsx_runtime8.jsx("span", {
                        children: "File"
                      })
                    }),
                    /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                      style: { padding: "10px" },
                      children: [
                        /* @__PURE__ */ jsx_runtime8.jsx("strong", {
                          children: nav.inspector_file.title
                        }),
                        nav.inspector_file.subtitle && /* @__PURE__ */ jsx_runtime8.jsx("p", {
                          className: "trove-row-subtitle",
                          children: nav.inspector_file.subtitle
                        })
                      ]
                    })
                  ]
                })
              ]
            })
          ]
        });
      }
    }
    if (rows.length === 0 || phase.phase === "empty") {
      return /* @__PURE__ */ jsx_runtime8.jsx(EmptyState, {
        kind: "empty"
      });
    }
    if (layout === "gallery") {
      return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
        "data-testid": "view-gallery-layout",
        className: "trove-gallery-layout",
        children: [
          snapshotSections.length > 0 && /* @__PURE__ */ jsx_runtime8.jsx("div", {
            className: "trove-gallery-section-strip",
            "data-testid": "view-sections",
            children: snapshotSections.map((section) => /* @__PURE__ */ jsx_runtime8.jsxs("span", {
              className: "trove-chip",
              "data-section-level": section.level,
              children: [
                section.label,
                section.continued_from_previous ? " (cont.)" : "",
                " · ",
                section.total_items
              ]
            }, section.section_id))
          }),
          /* @__PURE__ */ jsx_runtime8.jsx(VirtualizedGrid, {
            items: rows,
            getItemKey: (row) => row.row_id,
            tileWidth: effectiveTileWidth,
            minTileWidth: 120,
            aspectRatio: 4 / 3,
            footerHeight: 56,
            estimatedViewportHeight,
            generation: snapshot.generation,
            hasNext: snapshot.has_next,
            hasPrevious: snapshot.has_previous,
            loading: phase.phase === "loading",
            onReachEnd: handleReachEnd,
            onReachStart: handleReachStart,
            ...onViewportAnchorChange || onVisibleRangeChange ? { onViewportChange: handleViewportChange } : {},
            restoreAnchor: effectiveRestoreAnchor,
            selectedKey: snapshot.selection ?? null,
            onSelectKey: (rowId) => onIntent({ kind: "select", row_id: rowId }),
            onActivateKey: (rowId, row) => activateRow(rowId, row),
            onKeyShortcut: handleListShortcut,
            ariaLabel: `${snapshot.title} gallery`,
            className: "trove-gallery-vgrid",
            renderTile: (row, _index, meta) => {
              const visibleFields = filterVisibleRowFields(row);
              const highlightedCount = row.highlighted_member_ids?.length ?? 0;
              return /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                className: "trove-gallery-card",
                "data-selected": meta.selected ? "true" : "false",
                style: { height: "100%" },
                children: [
                  /* @__PURE__ */ jsx_runtime8.jsx("div", {
                    className: "trove-gallery-thumb",
                    children: renderRowThumbnail ? renderRowThumbnail(row) : row.media_ref?.media_kind ?? "No preview"
                  }),
                  /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                    className: "trove-row-title-block",
                    children: [
                      /* @__PURE__ */ jsx_runtime8.jsx("span", {
                        className: "trove-row-title",
                        children: row.title
                      }),
                      highlightedCount > 0 && /* @__PURE__ */ jsx_runtime8.jsxs("span", {
                        className: "trove-badge",
                        "data-tone": "accent",
                        "data-testid": "row-batch-highlight-badge",
                        children: [
                          "+",
                          highlightedCount,
                          " new"
                        ]
                      })
                    ]
                  }),
                  visibleFields.length > 0 && /* @__PURE__ */ jsx_runtime8.jsx("div", {
                    className: "trove-row-fields",
                    children: visibleFields.map((field) => /* @__PURE__ */ jsx_runtime8.jsx("span", {
                      "data-field-key": field.key,
                      children: formatRowField(field)
                    }, field.key))
                  })
                ]
              });
            }
          })
        ]
      });
    }
    const stickyHeader = snapshot.list_columns.show_sticky_header && headerColumns.length > 0 ? /* @__PURE__ */ jsx_runtime8.jsx(VirtualListHeader, {
      columns: headerColumns,
      sortField: effectiveSortField,
      sortDirection: effectiveSortDirection,
      ...onSortColumn ? { onSort: onSortColumn } : {
        onSort: (fieldKey) => onIntent({ kind: "sort_by_field", field_key: fieldKey })
      },
      onResizeColumn: (fieldKey, width) => onIntent({ kind: "resize_list_column", field_key: fieldKey, width }),
      onReorderColumn: (fromIndex, toIndex) => onIntent({ kind: "reorder_list_column", from_index: fromIndex, to_index: toIndex })
    }) : undefined;
    return /* @__PURE__ */ jsx_runtime8.jsx("div", {
      "data-testid": "view-list-layout",
      "data-compact": snapshot.list_columns.is_compact ? "true" : "false",
      className: "trove-list-layout",
      children: /* @__PURE__ */ jsx_runtime8.jsx(VirtualizedList, {
        items: rows,
        getItemKey: (row) => row.row_id,
        rowHeight,
        sections: virtualSections,
        renderSectionHeader,
        stickyHeader,
        estimatedViewportHeight,
        generation: snapshot.generation,
        hasNext: snapshot.has_next,
        hasPrevious: snapshot.has_previous,
        loading: phase.phase === "loading",
        onReachEnd: handleReachEnd,
        onReachStart: handleReachStart,
        ...onViewportAnchorChange || onVisibleRangeChange ? { onViewportChange: handleViewportChange } : {},
        restoreAnchor: effectiveRestoreAnchor,
        selectedKey: snapshot.selection ?? null,
        onSelectKey: (rowId) => onIntent({ kind: "select", row_id: rowId }),
        onActivateKey: (rowId, row) => activateRow(rowId, row),
        onKeyShortcut: handleListShortcut,
        ariaLabel: `${snapshot.title} rows`,
        className: "trove-list-vlist",
        renderItem: (row) => {
          const visibleFields = filterVisibleRowFields(row);
          const highlightedCount = row.highlighted_member_ids?.length ?? 0;
          return /* @__PURE__ */ jsx_runtime8.jsxs(jsx_runtime8.Fragment, {
            children: [
              /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                className: "trove-row-main",
                children: [
                  renderRowThumbnail && /* @__PURE__ */ jsx_runtime8.jsx("span", {
                    className: "trove-row-thumb",
                    children: renderRowThumbnail(row)
                  }),
                  /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                    className: "trove-row-title-block",
                    children: [
                      /* @__PURE__ */ jsx_runtime8.jsx("span", {
                        className: "trove-row-title",
                        children: row.title
                      }),
                      shouldShowSubtitle(row) && /* @__PURE__ */ jsx_runtime8.jsx("span", {
                        className: "trove-row-subtitle",
                        "data-testid": `row-subtitle-${row.row_id}`,
                        children: row.subtitle
                      })
                    ]
                  })
                ]
              }),
              highlightedCount > 0 && /* @__PURE__ */ jsx_runtime8.jsxs("span", {
                className: "trove-badge",
                "data-tone": "accent",
                "data-testid": "row-batch-highlight-badge",
                children: [
                  "+",
                  highlightedCount,
                  " new"
                ]
              }),
              visibleFields.length > 0 && /* @__PURE__ */ jsx_runtime8.jsx("div", {
                className: "trove-row-fields",
                children: visibleFields.map((field) => /* @__PURE__ */ jsx_runtime8.jsx("span", {
                  "data-field-key": field.key,
                  children: formatRowField(field)
                }, field.key))
              }),
              row.badges && row.badges.length > 0 && /* @__PURE__ */ jsx_runtime8.jsx("div", {
                className: "trove-toolbar-group",
                children: row.badges.map((badge) => /* @__PURE__ */ jsx_runtime8.jsx("span", {
                  className: "trove-badge",
                  "data-tone": badge.tone,
                  children: badge.label
                }, badge.key))
              }),
              renderRowActions(row)
            ]
          });
        }
      })
    });
  };
  return /* @__PURE__ */ jsx_runtime8.jsxs("section", {
    className: className ? `trove-panel ${className}` : "trove-panel",
    "aria-label": snapshot.title,
    "data-testid": "view-browser-panel",
    "data-session-id": snapshot.session_id,
    "data-layout": snapshot.layout,
    onKeyDown: handleContainerKeyDown,
    children: [
      /* @__PURE__ */ jsx_runtime8.jsxs("header", {
        className: "trove-panel-toolbar",
        children: [
          /* @__PURE__ */ jsx_runtime8.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime8.jsx("h2", {
                className: "trove-panel-title",
                children: snapshot.title
              }),
              snapshot.search.is_active && snapshot.search.readiness === "catching_up" && /* @__PURE__ */ jsx_runtime8.jsx(StatusBadge, {
                status: "IndexCatchingUp"
              }),
              snapshot.batch_context?.has_pending_sync && /* @__PURE__ */ jsx_runtime8.jsxs("span", {
                className: "trove-badge",
                "data-tone": "warning",
                "data-testid": "view-batch-sync-pending",
                children: [
                  "Sync pending (",
                  snapshot.batch_context.pending_sync_file_ids?.length ?? 0,
                  ")"
                ]
              }),
              !effectiveCanRate && rateDisabledReason && /* @__PURE__ */ jsx_runtime8.jsx("span", {
                className: "trove-disabled-reason",
                "data-testid": "view-rate-disabled-reason",
                children: rateDisabledReason
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime8.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              snapshot.layout === "gallery" && /* @__PURE__ */ jsx_runtime8.jsxs("label", {
                className: "trove-toolbar-group",
                style: { gap: "4px" },
                children: [
                  /* @__PURE__ */ jsx_runtime8.jsx("span", {
                    className: "trove-disabled-reason",
                    children: "Zoom"
                  }),
                  /* @__PURE__ */ jsx_runtime8.jsx("input", {
                    type: "range",
                    min: 120,
                    max: 360,
                    step: 16,
                    value: effectiveTileWidth,
                    "aria-label": "Gallery tile size",
                    "data-testid": "gallery-zoom-slider",
                    onChange: (e) => {
                      const nextWidth = Number(e.target.value);
                      if (onGalleryTileWidthChange) {
                        onGalleryTileWidthChange(nextWidth);
                      } else {
                        setUncontrolledTileWidth(nextWidth);
                      }
                    }
                  })
                ]
              }),
              supportedLayouts.length > 1 && /* @__PURE__ */ jsx_runtime8.jsx("div", {
                role: "group",
                "aria-label": "View layout",
                className: "trove-toolbar-group",
                children: supportedLayouts.map((mode) => /* @__PURE__ */ jsx_runtime8.jsx("button", {
                  type: "button",
                  className: mode === snapshot.layout ? "trove-btn trove-btn-primary" : "trove-btn",
                  "aria-pressed": mode === snapshot.layout,
                  "data-layout-button": mode,
                  onClick: () => onIntent({ kind: "set_layout", layout: mode }),
                  children: LAYOUT_LABELS[mode]
                }, mode))
              }),
              snapshot.capabilities.can_search && (snapshot.search.input_expanded ? /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                className: "trove-toolbar-group",
                "data-testid": "search-bar",
                children: [
                  /* @__PURE__ */ jsx_runtime8.jsx("input", {
                    ref: searchInputRef,
                    type: "search",
                    autoFocus: true,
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
                  }),
                  /* @__PURE__ */ jsx_runtime8.jsx("button", {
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
                  })
                ]
              }) : /* @__PURE__ */ jsx_runtime8.jsx("button", {
                type: "button",
                className: "trove-btn",
                "aria-label": "Search",
                "data-testid": "view-search-trigger",
                "data-search-active": snapshot.search.is_active ? "true" : "false",
                onClick: () => onIntent({ kind: "enter_search" }),
                children: snapshot.search.is_active ? `Search: ${snapshot.search.query_text}` : "Search"
              })),
              showReRandomizeControl && /* @__PURE__ */ jsx_runtime8.jsxs("div", {
                className: "trove-dropdown-anchor",
                children: [
                  /* @__PURE__ */ jsx_runtime8.jsx(CapabilityButton, {
                    allowed: effectiveCanReRandomize,
                    disabledReason: readOnlyCeiling ? "Read-only ceiling active" : "Re-randomize is only available for views with a random order rule",
                    "aria-haspopup": randomOrderRules.length > 1 ? "menu" : undefined,
                    "aria-expanded": randomOrderRules.length > 1 ? randomMenuOpen : undefined,
                    "data-testid": "view-rerandomize-button",
                    onClick: handleReRandomizeButtonClick,
                    children: randomOrderRules.length > 1 ? "Re-randomize ▾" : "Re-randomize"
                  }),
                  randomMenuOpen && effectiveCanReRandomize && randomOrderRules.length > 1 && /* @__PURE__ */ jsx_runtime8.jsx("div", {
                    role: "menu",
                    "aria-label": "Choose random order rule",
                    className: "trove-dropdown-menu",
                    "data-testid": "rerandomize-rule-menu",
                    children: randomOrderRules.map((rule) => /* @__PURE__ */ jsx_runtime8.jsx("button", {
                      type: "button",
                      role: "menuitem",
                      className: "trove-btn trove-btn-quiet trove-dropdown-item",
                      "data-testid": `rerandomize-rule-${rule.rule_key}`,
                      onClick: () => triggerReRandomizeRule(rule),
                      children: formatRandomRuleLabel(rule)
                    }, rule.rule_key))
                  })
                ]
              }),
              onOpenViewEditor && /* @__PURE__ */ jsx_runtime8.jsx(CapabilityButton, {
                allowed: effectiveCanEdit,
                disabledReason: editDisabledReason ?? (readOnlyCeiling ? "Read-only ceiling active" : "Editing is disabled for this view source"),
                "data-testid": "view-edit-button",
                onClick: onOpenViewEditor,
                children: "Edit view"
              })
            ]
          })
        ]
      }),
      effectiveConflictMessage && /* @__PURE__ */ jsx_runtime8.jsxs("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        "data-testid": "view-conflict-banner",
        children: [
          /* @__PURE__ */ jsx_runtime8.jsxs("span", {
            children: [
              "View definition conflict: ",
              effectiveConflictMessage
            ]
          }),
          /* @__PURE__ */ jsx_runtime8.jsx("button", {
            type: "button",
            className: "trove-btn trove-btn-primary",
            "data-testid": "view-conflict-reload-button",
            onClick: () => {
              if (onReloadDefinition) {
                onReloadDefinition();
              } else {
                onIntent({ kind: "apply_refresh" });
              }
            },
            children: "Reload definition"
          })
        ]
      }),
      renderRefreshNotice(),
      snapshot.media_error && /* @__PURE__ */ jsx_runtime8.jsxs("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        children: [
          /* @__PURE__ */ jsx_runtime8.jsx("span", {
            children: snapshot.media_error.message
          }),
          snapshot.media_error.error_id && /* @__PURE__ */ jsx_runtime8.jsx("span", {
            className: "trove-error-id",
            children: snapshot.media_error.error_id
          })
        ]
      }),
      renderPhaseBody(),
      /* @__PURE__ */ jsx_runtime8.jsxs("footer", {
        className: "trove-pagination",
        "data-testid": "view-pagination",
        children: [
          /* @__PURE__ */ jsx_runtime8.jsx("button", {
            type: "button",
            className: "trove-btn",
            disabled: !snapshot.has_previous,
            "data-testid": "view-page-prev",
            onClick: () => onIntent({ kind: "request_page", direction: { direction: "prev" } }),
            children: "Previous page"
          }),
          /* @__PURE__ */ jsx_runtime8.jsxs("span", {
            children: [
              snapshotRows.length,
              " shown · ",
              snapshot.total_rows,
              " total"
            ]
          }),
          /* @__PURE__ */ jsx_runtime8.jsx("button", {
            type: "button",
            className: "trove-btn",
            disabled: !snapshot.has_next,
            "data-testid": "view-page-next",
            onClick: () => onIntent({ kind: "request_page", direction: { direction: "next" } }),
            children: "Next page"
          })
        ]
      })
    ]
  });
}
// packages/panels/src/InspectorPanel.tsx
var jsx_runtime9 = __toESM(require_jsx_runtime(), 1);
function resolveInspectorUndoBlockState(commands, readOnly, undoInFlightOverride) {
  if (undoInFlightOverride === true)
    return "in_flight";
  let awaitingReconcile = false;
  for (const c of commands) {
    const isUndo = c.undo_of_command_id != null || c.action_key === "work.undoRating" || c.action_key === "work.undo_rating";
    if (!isUndo)
      continue;
    if (c.status.status === "queued" || c.status.status === "pending") {
      return "in_flight";
    }
    if (c.status.status === "unknown_awaiting_reconcile") {
      awaitingReconcile = true;
    }
  }
  if (awaitingReconcile)
    return "awaiting_reconcile";
  if (readOnly)
    return "read_only";
  return "ready";
}
function resolvedWorkId(disambiguation) {
  if (disambiguation.kind === "single_work")
    return disambiguation.work_id;
  if (disambiguation.kind === "ambiguous_multi_work") {
    return disambiguation.chosen_work_id ?? null;
  }
  return null;
}
function humanizeRatingReason(code) {
  switch (code) {
    case "select_work_to_disambiguate":
      return "Select a specific Work below before rating";
    case "orphan_file_no_work":
      return "Orphan file (preview only) — cannot be rated without a Work binding";
    case "rating100_locked":
      return "Rating field is locked";
    case "not_a_work":
      return "Selected entity is not a Work";
    case "no_selection":
      return "Select an item to inspect";
    default:
      return code ?? null;
  }
}
function InspectorPanel(props) {
  const {
    onIntent,
    onRateWork,
    onClearWorkRating,
    onOpenMember,
    onSelectRelation,
    actionCenter,
    latestUndo,
    undoInFlight,
    onUndo,
    highlightedMemberIds,
    conflictMessage,
    onReloadConflict,
    canWriteRating = true,
    writeDisabledReason,
    pendingRating = false,
    renderThumbnail,
    className
  } = props;
  const snapshot = useSnapshotInput(props);
  const { phase, detail } = snapshot;
  if (phase.phase === "empty" || phase.phase === "closed") {
    return /* @__PURE__ */ jsx_runtime9.jsx("aside", {
      className: className ? `trove-inspector ${className}` : "trove-inspector",
      "data-testid": "inspector-panel",
      children: /* @__PURE__ */ jsx_runtime9.jsx(EmptyState, {
        kind: "empty",
        title: "Nothing selected",
        description: "Select a Work, file, or cluster to inspect metadata, relations, and rating."
      })
    });
  }
  if (phase.phase === "loading") {
    return /* @__PURE__ */ jsx_runtime9.jsx("aside", {
      className: className ? `trove-inspector ${className}` : "trove-inspector",
      "data-testid": "inspector-panel",
      children: /* @__PURE__ */ jsx_runtime9.jsx("div", {
        role: "status",
        children: "Loading inspector details…"
      })
    });
  }
  if (phase.phase === "permission_denied") {
    return /* @__PURE__ */ jsx_runtime9.jsx("aside", {
      className: className ? `trove-inspector ${className}` : "trove-inspector",
      "data-testid": "inspector-panel",
      children: /* @__PURE__ */ jsx_runtime9.jsx(EmptyState, {
        kind: "permission_denied"
      })
    });
  }
  if (phase.phase === "error") {
    return /* @__PURE__ */ jsx_runtime9.jsx("aside", {
      className: className ? `trove-inspector ${className}` : "trove-inspector",
      "data-testid": "inspector-panel",
      children: /* @__PURE__ */ jsx_runtime9.jsx(EmptyState, {
        kind: "error",
        description: phase.error.message,
        errorId: phase.error.error_id ?? null
      })
    });
  }
  if (!detail) {
    return /* @__PURE__ */ jsx_runtime9.jsx("aside", {
      className: className ? `trove-inspector ${className}` : "trove-inspector",
      "data-testid": "inspector-panel",
      children: /* @__PURE__ */ jsx_runtime9.jsx(EmptyState, {
        kind: "empty",
        title: "No detail loaded"
      })
    });
  }
  const workId = snapshot.resolved_work_id ?? resolvedWorkId(detail.disambiguation);
  const lockedFields = detail.locked_fields ?? [];
  const relations = detail.relations ?? [];
  const fields = detail.fields ?? [];
  const members = detail.members ?? [];
  const expectedVersion = detail.expected_version != null ? normalizeItemVersion(detail.expected_version) : null;
  const ratingLocked = lockedFields.includes("rating100");
  const ratingDisabled = !snapshot.can_rate || !canWriteRating || workId === null;
  const effectiveDisabledReason = !canWriteRating ? writeDisabledReason ?? "Rating writes are unavailable in this host" : humanizeRatingReason(snapshot.rating_disabled_reason);
  const actionCommands = actionCenter ? Object.values(actionCenter.commands ?? {}) : [];
  const effectiveUndo = latestUndo !== undefined ? latestUndo : actionCenter?.latest_undo && (!workId || actionCenter.latest_undo.work_id === workId) ? actionCenter.latest_undo : null;
  const undoReadOnly = Boolean(actionCenter?.read_only_ceiling) || !canWriteRating;
  const undoBlockState = resolveInspectorUndoBlockState(actionCommands, undoReadOnly, undoInFlight);
  const effectiveUndoDisabled = undoBlockState !== "ready";
  const effectiveUndoDisabledReason = undoBlockState === "in_flight" ? "Undo command already in flight" : undoBlockState === "awaiting_reconcile" ? "Previous undo outcome is awaiting reconciliation" : undoBlockState === "read_only" ? writeDisabledReason ?? "Read-only ceiling active" : null;
  const actionConflictRecord = !conflictMessage && workId ? actionCommands.find((c) => c.target_entity_id === workId && c.status.status === "failed" && (c.status.error.code === "conflict" || c.status.error.code === "version_changed")) : undefined;
  const effectiveConflictMessage = conflictMessage ?? (actionConflictRecord && actionConflictRecord.status.status === "failed" ? actionConflictRecord.status.error.message : null);
  const highlightedSet = new Set(highlightedMemberIds ?? snapshot.highlighted_member_ids ?? []);
  return /* @__PURE__ */ jsx_runtime9.jsxs("aside", {
    className: className ? `trove-inspector ${className}` : "trove-inspector",
    "aria-label": "Item inspector",
    "data-testid": "inspector-panel",
    children: [
      /* @__PURE__ */ jsx_runtime9.jsxs("header", {
        className: "trove-toolbar-group",
        style: { justifyContent: "space-between" },
        children: [
          /* @__PURE__ */ jsx_runtime9.jsxs("div", {
            children: [
              /* @__PURE__ */ jsx_runtime9.jsx("h3", {
                className: "trove-panel-title",
                children: detail.title
              }),
              /* @__PURE__ */ jsx_runtime9.jsxs("div", {
                className: "trove-disabled-reason",
                children: [
                  detail.source_provider ? `${detail.source_provider} · ` : "",
                  detail.media_count,
                  " ",
                  detail.media_count === 1 ? "media item" : "media items"
                ]
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime9.jsx("button", {
            type: "button",
            className: "trove-btn trove-btn-quiet",
            "aria-label": "Clear inspector selection",
            onClick: () => onIntent({ kind: "clear" }),
            children: "×"
          })
        ]
      }),
      renderThumbnail && /* @__PURE__ */ jsx_runtime9.jsx("div", {
        className: "trove-gallery-thumb",
        children: renderThumbnail(detail)
      }),
      effectiveConflictMessage && /* @__PURE__ */ jsx_runtime9.jsxs("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        "data-testid": "inspector-conflict-banner",
        children: [
          /* @__PURE__ */ jsx_runtime9.jsxs("span", {
            children: [
              "Version conflict: ",
              effectiveConflictMessage
            ]
          }),
          onReloadConflict && /* @__PURE__ */ jsx_runtime9.jsx("button", {
            type: "button",
            className: "trove-btn trove-btn-primary",
            "data-testid": "inspector-conflict-reload-button",
            onClick: onReloadConflict,
            children: "Reload latest"
          })
        ]
      }),
      effectiveUndo && onUndo && /* @__PURE__ */ jsx_runtime9.jsxs("div", {
        className: "trove-banner",
        "data-tone": "accent",
        role: "status",
        "data-testid": "inspector-undo-banner",
        children: [
          /* @__PURE__ */ jsx_runtime9.jsxs("span", {
            children: [
              "Restore ",
              describeRating100(effectiveUndo.restore_rating100).label
            ]
          }),
          /* @__PURE__ */ jsx_runtime9.jsx("button", {
            type: "button",
            className: "trove-btn trove-btn-primary",
            disabled: effectiveUndoDisabled,
            "aria-disabled": effectiveUndoDisabled || undefined,
            "aria-busy": undoBlockState === "in_flight" || undoBlockState === "awaiting_reconcile" ? true : undefined,
            title: effectiveUndoDisabledReason ?? undefined,
            "data-disabled-reason": effectiveUndoDisabledReason ?? undefined,
            "data-testid": "inspector-undo-button",
            onClick: () => {
              if (effectiveUndoDisabled)
                return;
              onUndo(normalizeUndoToken(effectiveUndo));
            },
            children: undoBlockState === "in_flight" ? "Undoing…" : undoBlockState === "awaiting_reconcile" ? "Awaiting reconcile…" : "Undo"
          })
        ]
      }),
      detail.disambiguation.kind === "orphan_file" && /* @__PURE__ */ jsx_runtime9.jsx("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "inspector-orphan-indicator",
        children: /* @__PURE__ */ jsx_runtime9.jsxs("span", {
          children: [
            "Preview only — orphan file (",
            detail.disambiguation.file_id,
            ") has no visible Work binding. Rating is disabled."
          ]
        })
      }),
      detail.disambiguation.kind === "ambiguous_multi_work" && /* @__PURE__ */ jsx_runtime9.jsxs("div", {
        className: "trove-disambiguation-list",
        role: "radiogroup",
        "aria-label": "Select target Work",
        "data-testid": "inspector-disambiguation-picker",
        children: [
          /* @__PURE__ */ jsx_runtime9.jsx("strong", {
            children: "This file belongs to multiple Works — choose one before rating:"
          }),
          (detail.disambiguation.candidates ?? []).map((candidate) => {
            const chosen = detail.disambiguation.kind === "ambiguous_multi_work" && detail.disambiguation.chosen_work_id === candidate.work_id;
            return /* @__PURE__ */ jsx_runtime9.jsxs("button", {
              type: "button",
              role: "radio",
              "aria-checked": chosen,
              className: chosen ? "trove-btn trove-btn-primary" : "trove-btn",
              "data-candidate-work": candidate.work_id,
              onClick: () => onIntent({
                kind: "select_disambiguated_work",
                work_id: candidate.work_id
              }),
              children: [
                /* @__PURE__ */ jsx_runtime9.jsx("span", {
                  children: candidate.work_title
                }),
                /* @__PURE__ */ jsx_runtime9.jsxs("span", {
                  children: [
                    "(",
                    describeRating100(candidate.rating100).label,
                    ")"
                  ]
                })
              ]
            }, candidate.work_id);
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime9.jsx("section", {
        "aria-label": "Rating",
        children: /* @__PURE__ */ jsx_runtime9.jsx(RatingControl, {
          rating100: detail.rating100,
          locked: ratingLocked,
          disabled: ratingDisabled,
          disabledReason: effectiveDisabledReason,
          pending: pendingRating,
          onRate: (stars) => {
            if (!workId)
              return;
            if (onRateWork) {
              onRateWork(workId, stars, expectedVersion);
            } else {
              onIntent({
                kind: "prepare_write_action",
                action_key: "work.rate",
                params: { stars }
              });
            }
          },
          onClear: () => {
            if (!workId)
              return;
            if (onClearWorkRating) {
              onClearWorkRating(workId, expectedVersion);
            } else {
              onIntent({
                kind: "prepare_write_action",
                action_key: "work.clearRating",
                params: {}
              });
            }
          }
        })
      }),
      relations.length > 0 && /* @__PURE__ */ jsx_runtime9.jsx("section", {
        "aria-label": "Relations",
        "data-testid": "inspector-relations",
        children: /* @__PURE__ */ jsx_runtime9.jsx("div", {
          className: "trove-chips",
          children: relations.map((rel) => /* @__PURE__ */ jsx_runtime9.jsxs("button", {
            type: "button",
            className: "trove-chip",
            "data-relation": rel.relation,
            onClick: () => onSelectRelation?.(rel),
            children: [
              /* @__PURE__ */ jsx_runtime9.jsxs("span", {
                children: [
                  rel.relation,
                  ":"
                ]
              }),
              /* @__PURE__ */ jsx_runtime9.jsx("strong", {
                children: rel.label
              })
            ]
          }, `${rel.relation}:${rel.target_id}`))
        })
      }),
      fields.length > 0 && /* @__PURE__ */ jsx_runtime9.jsx("dl", {
        className: "trove-editor-section",
        "data-testid": "inspector-fields",
        children: fields.map((field) => /* @__PURE__ */ jsx_runtime9.jsxs("div", {
          style: { display: "flex", justifyContent: "space-between", gap: "8px" },
          children: [
            /* @__PURE__ */ jsx_runtime9.jsx("dt", {
              className: "trove-disabled-reason",
              children: field.key
            }),
            /* @__PURE__ */ jsx_runtime9.jsx("dd", {
              style: { margin: 0, fontSize: "12px" },
              children: field.value.kind === "text" ? field.value.value : field.value.kind === "integer" ? String(field.value.value) : field.value.kind === "rating100" ? describeRating100(field.value.value).label : field.value.kind === "string_list" ? (field.value.values ?? []).join(", ") : field.value.kind
            })
          ]
        }, field.key))
      }),
      members.length > 0 && /* @__PURE__ */ jsx_runtime9.jsx("section", {
        "aria-label": "Work members",
        "data-testid": "inspector-members",
        children: /* @__PURE__ */ jsx_runtime9.jsx("div", {
          className: "trove-toolbar-group",
          style: { flexDirection: "column", alignItems: "stretch" },
          children: members.map((member) => {
            const isHighlighted = highlightedSet.has(member.file_id) || highlightedSet.has(member.artifact_id) || highlightedSet.has(member.binding_id);
            return /* @__PURE__ */ jsx_runtime9.jsxs("button", {
              type: "button",
              className: isHighlighted ? "trove-btn trove-member-highlighted" : "trove-btn",
              style: { justifyContent: "space-between" },
              "data-batch-highlighted": isHighlighted ? "true" : "false",
              onClick: () => onOpenMember?.(member),
              children: [
                /* @__PURE__ */ jsx_runtime9.jsx("span", {
                  children: member.title
                }),
                /* @__PURE__ */ jsx_runtime9.jsxs("span", {
                  className: "trove-toolbar-group",
                  children: [
                    isHighlighted && /* @__PURE__ */ jsx_runtime9.jsx("span", {
                      className: "trove-badge",
                      "data-tone": "accent",
                      "data-testid": `inspector-member-highlight-${member.binding_id}`,
                      children: "New in batch"
                    }),
                    /* @__PURE__ */ jsx_runtime9.jsx("span", {
                      className: "trove-badge",
                      children: member.media_kind
                    })
                  ]
                })
              ]
            }, member.binding_id);
          })
        })
      })
    ]
  });
}
// packages/panels/src/ActionBarPanel.tsx
var jsx_runtime10 = __toESM(require_jsx_runtime(), 1);
function resolveUndoBlockState(commands, readOnlyCeiling, undoInFlightOverride) {
  if (undoInFlightOverride === true)
    return "in_flight";
  let awaitingReconcile = false;
  for (const c of commands) {
    const isUndo = c.undo_of_command_id != null || c.action_key === "work.undoRating" || c.action_key === "work.undo_rating";
    if (!isUndo)
      continue;
    if (c.status.status === "queued" || c.status.status === "pending") {
      return "in_flight";
    }
    if (c.status.status === "unknown_awaiting_reconcile") {
      awaitingReconcile = true;
    }
  }
  if (awaitingReconcile)
    return "awaiting_reconcile";
  if (readOnlyCeiling)
    return "read_only";
  return "ready";
}
function ActionBarPanel(props) {
  const {
    onIntent,
    actions = [],
    onRunAction,
    onReloadConflict,
    onUndo,
    undoInFlight,
    createCommandId = generateUuidV7,
    syncStatus,
    className
  } = props;
  const snapshot = useSnapshotInput(props);
  const allCommands = Object.values(snapshot.commands ?? {});
  const undoBlockState = resolveUndoBlockState(allCommands, Boolean(snapshot.read_only_ceiling), undoInFlight);
  const isUndoDisabled = undoBlockState !== "ready";
  const undoDisabledReason = undoBlockState === "in_flight" ? "Undo command already in flight" : undoBlockState === "awaiting_reconcile" ? "Previous undo outcome is awaiting reconciliation" : undoBlockState === "read_only" ? "Read-only ceiling active" : null;
  const pendingCommands = allCommands.filter((c) => c.status.status === "queued" || c.status.status === "pending");
  const uncertainCommands = allCommands.filter((c) => c.status.status === "unknown_awaiting_reconcile");
  const conflictCommands = allCommands.filter((c) => c.status.status === "failed" && (c.status.error.code === "conflict" || c.status.error.code === "version_changed"));
  const otherFailures = allCommands.filter((c) => c.status.status === "failed" && c.status.error.code !== "conflict" && c.status.error.code !== "version_changed");
  const undo = snapshot.latest_undo ?? null;
  return /* @__PURE__ */ jsx_runtime10.jsxs("section", {
    className: className ? `trove-panel ${className}` : "trove-panel",
    "aria-label": "Action bar",
    "data-testid": "action-bar-panel",
    children: [
      /* @__PURE__ */ jsx_runtime10.jsxs("div", {
        className: "trove-toolbar-group",
        children: [
          actions.map((action) => /* @__PURE__ */ jsx_runtime10.jsx(CapabilityButton, {
            allowed: action.enabled,
            disabledReason: action.disabled_reason ?? null,
            "data-action-key": action.key,
            onClick: () => onRunAction?.(action),
            children: action.key
          }, action.key)),
          syncStatus && /* @__PURE__ */ jsx_runtime10.jsx(StatusBadge, {
            status: syncStatus
          }),
          pendingCommands.length > 0 && /* @__PURE__ */ jsx_runtime10.jsxs("span", {
            className: "trove-badge",
            "data-tone": "accent",
            "data-testid": "action-pending-badge",
            children: [
              pendingCommands.length,
              " pending"
            ]
          }),
          uncertainCommands.length > 0 && /* @__PURE__ */ jsx_runtime10.jsxs("span", {
            className: "trove-toolbar-group",
            "data-testid": "action-uncertain-badge",
            children: [
              /* @__PURE__ */ jsx_runtime10.jsxs("span", {
                className: "trove-badge",
                "data-tone": "warning",
                children: [
                  uncertainCommands.length,
                  " awaiting verification"
                ]
              }),
              /* @__PURE__ */ jsx_runtime10.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "reconcile_pending" }),
                children: "Reconcile"
              })
            ]
          })
        ]
      }),
      undo && /* @__PURE__ */ jsx_runtime10.jsxs("div", {
        className: "trove-banner",
        "data-tone": "accent",
        role: "status",
        "data-testid": "rating-undo-toast",
        children: [
          /* @__PURE__ */ jsx_runtime10.jsxs("span", {
            children: [
              "Rating updated for ",
              undo.work_id,
              undo.retain_playback ? " (playback kept)" : "",
              " · Restore",
              " ",
              describeRating100(undo.restore_rating100).label
            ]
          }),
          /* @__PURE__ */ jsx_runtime10.jsx("button", {
            type: "button",
            className: "trove-btn trove-btn-primary",
            disabled: isUndoDisabled,
            "aria-disabled": isUndoDisabled || undefined,
            "aria-busy": undoBlockState === "in_flight" || undoBlockState === "awaiting_reconcile" ? true : undefined,
            title: undoDisabledReason ?? undefined,
            "data-disabled-reason": undoDisabledReason ?? undefined,
            "data-testid": "rating-undo-button",
            onClick: () => {
              if (isUndoDisabled)
                return;
              const normalizedUndo = normalizeUndoToken(undo);
              if (onUndo) {
                onUndo(normalizedUndo);
              } else {
                onIntent({
                  kind: "dispatch_undo",
                  new_command_id: createCommandId(),
                  undo_token: normalizedUndo
                });
              }
            },
            children: undoBlockState === "in_flight" ? "Undoing…" : undoBlockState === "awaiting_reconcile" ? "Awaiting reconcile…" : "Undo"
          })
        ]
      }),
      conflictCommands.map((record) => {
        const message = record.status.status === "failed" ? record.status.error.message : "Version conflict";
        return /* @__PURE__ */ jsx_runtime10.jsxs("div", {
          className: "trove-banner",
          "data-tone": "error",
          role: "alert",
          "data-testid": "action-conflict-banner",
          children: [
            /* @__PURE__ */ jsx_runtime10.jsxs("span", {
              children: [
                "Conflict on ",
                record.action_key,
                " (",
                record.target_entity_id,
                "): ",
                message
              ]
            }),
            /* @__PURE__ */ jsx_runtime10.jsxs("div", {
              className: "trove-toolbar-group",
              children: [
                onReloadConflict && /* @__PURE__ */ jsx_runtime10.jsx("button", {
                  type: "button",
                  className: "trove-btn trove-btn-primary",
                  "data-testid": "action-conflict-reload",
                  onClick: () => onReloadConflict({
                    ...record,
                    frozen: {
                      ...record.frozen,
                      ...record.frozen.expected_version !== undefined ? {
                        expected_version: record.frozen.expected_version === null ? null : normalizeItemVersion(record.frozen.expected_version)
                      } : {}
                    }
                  }),
                  children: "Reload latest"
                }),
                /* @__PURE__ */ jsx_runtime10.jsx("button", {
                  type: "button",
                  className: "trove-btn trove-btn-quiet",
                  onClick: () => onIntent({ kind: "dismiss_settled", command_id: record.command_id }),
                  children: "Dismiss"
                })
              ]
            })
          ]
        }, record.command_id);
      }),
      otherFailures.map((record) => {
        if (record.status.status !== "failed")
          return null;
        return /* @__PURE__ */ jsx_runtime10.jsxs("div", {
          className: "trove-banner",
          "data-tone": "error",
          role: "alert",
          children: [
            /* @__PURE__ */ jsx_runtime10.jsxs("span", {
              children: [
                record.action_key,
                " failed: ",
                record.status.error.message
              ]
            }),
            /* @__PURE__ */ jsx_runtime10.jsx("button", {
              type: "button",
              className: "trove-btn trove-btn-quiet",
              onClick: () => onIntent({ kind: "dismiss_settled", command_id: record.command_id }),
              children: "Dismiss"
            })
          ]
        }, record.command_id);
      })
    ]
  });
}
// packages/panels/src/ViewEditorPanel.tsx
var import_react11 = __toESM(require_react(), 1);
var jsx_runtime11 = __toESM(require_jsx_runtime(), 1);
var DEFAULT_SOURCES = [
  "works",
  "directory",
  "similar",
  "items",
  "subscriptions",
  "jobs"
];
var DEFAULT_FIELDS = [
  { key: "work.title", label: "Title", format: "text", sortable: true },
  { key: "work.rating100", label: "Rating", format: "rating", groupable: true, sortable: true },
  { key: "work.latestImport", label: "Latest Import", format: "date", groupable: true, sortable: true },
  { key: "work.mediaCount", label: "Media Count", format: "number", sortable: true },
  { key: "work.source", label: "Source", format: "badge", groupable: true, sortable: true },
  { key: "similarity", label: "Similarity Tier", format: "badge", groupable: true, sortable: true },
  { key: "savingsBand", label: "Savings Band", format: "badge", groupable: true, sortable: true },
  { key: "cluster", label: "Cluster", format: "text", groupable: true },
  { key: "clarityRank", label: "Clarity Rank", format: "number", sortable: true }
];
var DEFAULT_ACTIONS = [
  { key: "work.rate", label: "Rate Work (stars)", scope: "row", input: "stars" },
  { key: "work.clearRating", label: "Clear Work Rating", scope: "row" },
  { key: "item.open", label: "Open Item", scope: "row" },
  { key: "item.preview", label: "Preview Item", scope: "row" }
];
function sourceKindToViewSource(kind) {
  switch (kind) {
    case "items":
      return { kind: "Items" };
    case "works":
      return { kind: "Works" };
    case "directory":
      return { kind: "Directory" };
    case "search":
      return { kind: "Search" };
    case "similar":
      return { kind: "Similar" };
    case "subscriptions":
      return { kind: "Subscriptions" };
    case "jobs":
      return { kind: "Jobs" };
    case "job_targets":
      return { kind: "JobTargets" };
  }
}
function viewSourceToKind(source) {
  switch (source.kind) {
    case "Items":
      return "items";
    case "Works":
      return "works";
    case "Directory":
      return "directory";
    case "Search":
      return "search";
    case "Similar":
      return "similar";
    case "Subscriptions":
      return "subscriptions";
    case "Jobs":
      return "jobs";
    case "JobTargets":
      return "job_targets";
  }
}
function describePredicate(pred) {
  if (!pred)
    return "No filter (all visible items)";
  if ("all" in pred)
    return `ALL(${(pred.all ?? []).map(describePredicate).join(" AND ")})`;
  if ("any" in pred)
    return `ANY(${(pred.any ?? []).map(describePredicate).join(" OR ")})`;
  if ("not" in pred)
    return `NOT(${describePredicate(pred.not)})`;
  if ("time_range" in pred) {
    return `${pred.time_range.field} in [${pred.time_range.timezone}]`;
  }
  return `${pred.field} ${pred.op}${pred.value !== undefined ? ` ${JSON.stringify(pred.value)}` : ""}`;
}
function ViewEditorPanel(props) {
  const {
    onIntent,
    onConflictRebase,
    onReconcilePendingSaveAs,
    availableSources = DEFAULT_SOURCES,
    availableFields = DEFAULT_FIELDS,
    availableActions = DEFAULT_ACTIONS,
    createCommandId = generateUuidV7,
    className
  } = props;
  const snapshot = useSnapshotInput(props);
  const { draft, permissions, phase, preview, source_change_impact: impact } = snapshot;
  const normalizedDraft = normalizeViewSpec(draft);
  const [minStarsDraft, setMinStarsDraft] = import_react11.useState(4);
  const [newGroupField, setNewGroupField] = import_react11.useState(availableFields[0]?.key ?? "work.source");
  const [newOrderField, setNewOrderField] = import_react11.useState(availableFields[0]?.key ?? "work.rating100");
  const [newOrderDirection, setNewOrderDirection] = import_react11.useState("desc");
  const [newPresentationField, setNewPresentationField] = import_react11.useState(availableFields[0]?.key ?? "work.title");
  const [saveAsName, setSaveAsName] = import_react11.useState(`${normalizedDraft.name} (Copy)`);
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
  return /* @__PURE__ */ jsx_runtime11.jsxs("section", {
    className: className ? `trove-panel ${className}` : "trove-panel",
    "aria-label": "View editor",
    "data-testid": "view-editor-panel",
    "data-phase": phase.phase,
    children: [
      /* @__PURE__ */ jsx_runtime11.jsxs("header", {
        className: "trove-panel-toolbar",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            style: { flex: 1 },
            children: [
              /* @__PURE__ */ jsx_runtime11.jsxs("label", {
                style: { display: "inline-flex", alignItems: "center", gap: "6px" },
                children: [
                  /* @__PURE__ */ jsx_runtime11.jsx("span", {
                    className: "trove-disabled-reason",
                    children: "View name"
                  }),
                  /* @__PURE__ */ jsx_runtime11.jsx("input", {
                    type: "text",
                    className: "trove-input",
                    "aria-label": "View name",
                    value: normalizedDraft.name,
                    "data-testid": "editor-name-input",
                    onChange: (e) => onIntent({ kind: "set_name", name: e.target.value })
                  })
                ]
              }),
              snapshot.dirty && /* @__PURE__ */ jsx_runtime11.jsx("span", {
                className: "trove-badge",
                "data-tone": "warning",
                children: "Unsaved changes"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("span", {
                className: "trove-badge",
                "data-tone": "neutral",
                children: phase.phase
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                "data-testid": "editor-preview-button",
                disabled: phase.phase === "previewing",
                onClick: () => onIntent({ kind: "request_preview" }),
                children: phase.phase === "previewing" ? "Previewing…" : "Live preview"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn trove-btn-quiet",
                "data-testid": "editor-cancel-button",
                onClick: () => onIntent({ kind: "cancel" }),
                children: "Cancel"
              })
            ]
          })
        ]
      }),
      !permissions.can_write_views && /* @__PURE__ */ jsx_runtime11.jsx("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        children: /* @__PURE__ */ jsx_runtime11.jsx("span", {
          children: "Read-only access: in-place Save is disabled. You can preview or Save As a new copy."
        })
      }),
      validationErrors.length > 0 && /* @__PURE__ */ jsx_runtime11.jsx("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        "data-testid": "editor-validation-errors",
        children: /* @__PURE__ */ jsx_runtime11.jsx("ul", {
          style: { margin: 0, paddingLeft: "18px" },
          children: validationErrors.map((err, idx) => /* @__PURE__ */ jsx_runtime11.jsx("li", {
            children: err
          }, idx))
        })
      }),
      phase.phase === "error" && /* @__PURE__ */ jsx_runtime11.jsx("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        children: /* @__PURE__ */ jsx_runtime11.jsx("span", {
          children: phase.error.message
        })
      }),
      snapshot.pending_save_as && (() => {
        const canReconcilePendingSaveAs = permissions.can_write_views && phase.phase !== "saving";
        const reconcileDisabledReason = !permissions.can_write_views ? "Read-only permission: cannot reconcile pending Save As" : phase.phase === "saving" ? "Save operation currently in progress" : null;
        return /* @__PURE__ */ jsx_runtime11.jsxs("div", {
          className: "trove-banner",
          "data-tone": "warning",
          role: "status",
          "data-testid": "editor-pending-save-as-banner",
          children: [
            /* @__PURE__ */ jsx_runtime11.jsxs("span", {
              children: [
                'Pending Save As "',
                snapshot.pending_save_as.new_name,
                '" (',
                /* @__PURE__ */ jsx_runtime11.jsx("code", {
                  children: snapshot.pending_save_as.command_id
                }),
                ")",
                snapshot.pending_save_as.reason ? ` — ${snapshot.pending_save_as.reason}` : ""
              ]
            }),
            /* @__PURE__ */ jsx_runtime11.jsx(CapabilityButton, {
              allowed: canReconcilePendingSaveAs,
              disabledReason: reconcileDisabledReason,
              variant: "primary",
              "data-testid": "editor-reconcile-save-as-button",
              onClick: () => {
                if (!canReconcilePendingSaveAs)
                  return;
                if (onReconcilePendingSaveAs) {
                  onReconcilePendingSaveAs();
                } else {
                  onIntent({ kind: "reconcile_pending_save_as" });
                }
              },
              children: "Reconcile Save As"
            })
          ]
        });
      })(),
      /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("h4", {
            children: "Data source"
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-toolbar-group",
            children: /* @__PURE__ */ jsx_runtime11.jsx("select", {
              className: "trove-select",
              "aria-label": "Data source",
              value: viewSourceToKind(normalizedDraft.source),
              "data-testid": "editor-source-select",
              onChange: (e) => onIntent({
                kind: "change_source",
                source: sourceKindToViewSource(e.target.value)
              }),
              children: availableSources.map((src) => /* @__PURE__ */ jsx_runtime11.jsx("option", {
                value: src,
                children: src
              }, src))
            })
          }),
          hasSourceImpact && /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-banner",
            "data-tone": "warning",
            role: "alert",
            "data-testid": "editor-source-impact",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsxs("span", {
                children: [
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
                ]
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "strip_invalid_for_source" }),
                children: "Strip invalidated rules"
              })
            ]
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("h4", {
            children: "Filters"
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-disabled-reason",
            "data-testid": "editor-predicate-summary",
            children: describePredicate(normalizedDraft.query.where)
          }),
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsx("select", {
                className: "trove-select",
                "aria-label": "Minimum stars",
                value: minStarsDraft,
                onChange: (e) => setMinStarsDraft(Number(e.target.value)),
                children: [1, 2, 3, 4, 5].map((n) => /* @__PURE__ */ jsx_runtime11.jsxs("option", {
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
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "add_min_stars_filter", min_stars: minStarsDraft }),
                children: "Add min-stars filter"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "add_unrated_filter" }),
                children: "Unrated only"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "add_media_presence_filter", field: "work.hasVideo", required: true }),
                children: "Has video"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn trove-btn-quiet",
                onClick: () => onIntent({ kind: "set_predicate", predicate: null }),
                children: "Clear filter"
              })
            ]
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("h4", {
            children: "Grouping chain"
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-toolbar-group",
            children: groups.length === 0 ? /* @__PURE__ */ jsx_runtime11.jsx("span", {
              className: "trove-disabled-reason",
              children: "No grouping (flat rows)"
            }) : groups.map((grp, idx) => /* @__PURE__ */ jsx_runtime11.jsxs("span", {
              className: "trove-chip",
              children: [
                /* @__PURE__ */ jsx_runtime11.jsxs("span", {
                  children: [
                    idx + 1,
                    ". ",
                    grp
                  ]
                }),
                idx > 0 && /* @__PURE__ */ jsx_runtime11.jsx("button", {
                  type: "button",
                  className: "trove-btn trove-btn-quiet",
                  "aria-label": `Move group ${grp} earlier`,
                  onClick: () => onIntent({ kind: "reorder_group", from_index: idx, to_index: idx - 1 }),
                  children: "←"
                }),
                /* @__PURE__ */ jsx_runtime11.jsx("button", {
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
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsx("select", {
                className: "trove-select",
                "aria-label": "Add group field",
                value: newGroupField,
                onChange: (e) => setNewGroupField(e.target.value),
                children: availableFields.map((f) => /* @__PURE__ */ jsx_runtime11.jsxs("option", {
                  value: f.key,
                  children: [
                    f.label,
                    " (",
                    f.key,
                    ")"
                  ]
                }, f.key))
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "set_groups", groups: [...groups, newGroupField] }),
                children: "Add group"
              })
            ]
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("h4", {
            children: "Scoped ordering"
          }),
          orders.map((order, idx) => {
            const desc = orderTargets.find((t) => t.order_index === idx);
            const invalidScope = invalidatedOrderIndices.includes(idx);
            const scopeLabel = order.scope.length === 0 ? "Root []" : `[${order.scope.join(" → ")}]`;
            const targetLabel = desc ? desc.sorts_group_field ? `Sorts group: ${desc.sorts_group_field}` : "Sorts rows" : "Sorts rows";
            return /* @__PURE__ */ jsx_runtime11.jsxs("div", {
              className: "trove-banner",
              "data-tone": invalidScope ? "warning" : undefined,
              "data-testid": `editor-order-row-${idx}`,
              children: [
                /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                  children: [
                    /* @__PURE__ */ jsx_runtime11.jsx("strong", {
                      children: scopeLabel
                    }),
                    " · ",
                    targetLabel,
                    " ·",
                    " ",
                    order.kind.kind === "field" ? /* @__PURE__ */ jsx_runtime11.jsxs("span", {
                      children: [
                        order.kind.field,
                        " (",
                        order.kind.direction,
                        ")"
                      ]
                    }) : /* @__PURE__ */ jsx_runtime11.jsxs("span", {
                      children: [
                        "Random (seed: ",
                        order.kind.seed,
                        ")"
                      ]
                    }),
                    invalidScope && /* @__PURE__ */ jsx_runtime11.jsx("span", {
                      className: "trove-badge",
                      "data-tone": "warning",
                      children: "Invalid scope — update scope"
                    })
                  ]
                }),
                /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                  className: "trove-toolbar-group",
                  children: [
                    order.kind.kind === "field" && /* @__PURE__ */ jsx_runtime11.jsx("button", {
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
                    order.kind.kind === "random" && /* @__PURE__ */ jsx_runtime11.jsx(CapabilityButton, {
                      allowed: permissions.can_write_views,
                      disabledReason: "Read-only users can Save As to re-randomize their own copy",
                      variant: "primary",
                      "data-testid": "editor-rerandomize-button",
                      onClick: () => onIntent({ kind: "re_randomize", order_index: idx, new_seed: null }),
                      children: "Re-randomize"
                    }),
                    idx > 0 && /* @__PURE__ */ jsx_runtime11.jsx("button", {
                      type: "button",
                      className: "trove-btn trove-btn-quiet",
                      onClick: () => onIntent({ kind: "reorder_order", from_index: idx, to_index: idx - 1 }),
                      children: "↑"
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsx("button", {
                      type: "button",
                      className: "trove-btn trove-btn-quiet",
                      onClick: () => onIntent({ kind: "remove_order", index: idx }),
                      children: "Remove"
                    })
                  ]
                })
              ]
            }, idx);
          }),
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsx("select", {
                className: "trove-select",
                "aria-label": "Order field",
                value: newOrderField,
                onChange: (e) => setNewOrderField(e.target.value),
                children: availableFields.map((f) => /* @__PURE__ */ jsx_runtime11.jsx("option", {
                  value: f.key,
                  children: f.label
                }, f.key))
              }),
              /* @__PURE__ */ jsx_runtime11.jsxs("select", {
                className: "trove-select",
                "aria-label": "Order direction",
                value: newOrderDirection,
                onChange: (e) => setNewOrderDirection(e.target.value),
                children: [
                  /* @__PURE__ */ jsx_runtime11.jsx("option", {
                    value: "desc",
                    children: "Descending"
                  }),
                  /* @__PURE__ */ jsx_runtime11.jsx("option", {
                    value: "asc",
                    children: "Ascending"
                  })
                ]
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({
                  kind: "add_order",
                  order: {
                    scope: groups,
                    kind: { kind: "field", field: newOrderField, direction: newOrderDirection }
                  }
                }),
                children: "Add sort rule"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "add_random_order", scope: groups, seed: null }),
                children: "Add random order"
              })
            ]
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("h4", {
            children: "Layout, fields & actions"
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-toolbar-group",
            children: ["list", "gallery", "column"].map((layout) => /* @__PURE__ */ jsx_runtime11.jsx("button", {
              type: "button",
              className: normalizedDraft.presentation.layout === layout ? "trove-btn trove-btn-primary" : "trove-btn",
              "aria-pressed": normalizedDraft.presentation.layout === layout,
              onClick: () => onIntent({ kind: "set_layout", layout }),
              children: layout
            }, layout))
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-chips",
            "data-testid": "editor-presentation-fields",
            children: presentationFields.map((field, idx) => /* @__PURE__ */ jsx_runtime11.jsxs("span", {
              className: "trove-chip",
              children: [
                /* @__PURE__ */ jsx_runtime11.jsx("span", {
                  children: field.key
                }),
                idx > 0 && /* @__PURE__ */ jsx_runtime11.jsx("button", {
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
                /* @__PURE__ */ jsx_runtime11.jsx("button", {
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
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsx("select", {
                className: "trove-select",
                "aria-label": "Add presentation field",
                value: newPresentationField,
                "data-testid": "editor-add-field-select",
                onChange: (e) => setNewPresentationField(e.target.value),
                children: availableFields.map((f) => /* @__PURE__ */ jsx_runtime11.jsxs("option", {
                  value: f.key,
                  children: [
                    f.label,
                    " (",
                    f.key,
                    ")"
                  ]
                }, f.key))
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                "data-testid": "editor-add-field-button",
                onClick: () => {
                  const chosen = availableFields.find((f) => f.key === newPresentationField);
                  if (!chosen)
                    return;
                  onIntent({
                    kind: "set_presentation",
                    presentation: {
                      layout: normalizedDraft.presentation.layout,
                      fields: [...presentationFields, { key: chosen.key, format: chosen.format }],
                      inspector: presentationInspector
                    }
                  });
                },
                children: "Add field"
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-toolbar-group",
            children: availableActions.map((opt) => {
              const active = actions.some((a) => a.key === opt.key);
              return /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: active ? "trove-btn trove-btn-primary" : "trove-btn",
                "aria-pressed": active,
                onClick: () => {
                  if (active) {
                    onIntent({
                      kind: "set_actions",
                      actions: actions.filter((a) => a.key !== opt.key)
                    });
                  } else {
                    onIntent({
                      kind: "add_action",
                      action: {
                        key: opt.key,
                        scope: opt.scope,
                        ...opt.input ? { input: opt.input } : {}
                      }
                    });
                  }
                },
                children: active ? `✓ ${opt.label}` : `+ ${opt.label}`
              }, opt.key);
            })
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        "data-testid": "editor-mount-section",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("h4", {
            children: "Directory mount"
          }),
          normalizedDraft.mount ? /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsxs("span", {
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
              /* @__PURE__ */ jsx_runtime11.jsx(CapabilityButton, {
                allowed: permissions.can_publish_mounts,
                disabledReason: "Publishing directory mounts requires mount-publish permission",
                "data-testid": "editor-mount-publish-toggle",
                onClick: () => {
                  if (!normalizedDraft.mount)
                    return;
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
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn trove-btn-quiet",
                "data-testid": "editor-clear-mount-button",
                onClick: () => onIntent({ kind: "set_mount", mount: null }),
                children: "Remove mount"
              })
            ]
          }) : /* @__PURE__ */ jsx_runtime11.jsx("div", {
            className: "trove-toolbar-group",
            children: /* @__PURE__ */ jsx_runtime11.jsx("span", {
              className: "trove-disabled-reason",
              "data-testid": "editor-mount-summary",
              children: "No directory mount configured"
            })
          })
        ]
      }),
      preview && /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-editor-section",
        "data-testid": "editor-preview-result",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsxs("h4", {
            children: [
              "Isolated preview (",
              preview.total_rows,
              " rows — zero writes)"
            ]
          }),
          /* @__PURE__ */ jsx_runtime11.jsx("ul", {
            style: { margin: 0, paddingLeft: "18px", fontSize: "12px" },
            children: (preview.rows ?? []).slice(0, 5).map((row) => /* @__PURE__ */ jsx_runtime11.jsx("li", {
              children: row.title
            }, row.row_id))
          })
        ]
      }),
      showMountDiffGate && /* @__PURE__ */ jsx_runtime11.jsxs("div", {
        className: "trove-diff-dialog",
        role: "dialog",
        "aria-label": "Directory mount diff confirmation",
        "data-testid": "mount-diff-confirmation",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsx("strong", {
            children: "Directory mount changes require explicit confirmation"
          }),
          mountDiff ? /* @__PURE__ */ jsx_runtime11.jsxs(jsx_runtime11.Fragment, {
            children: [
              /* @__PURE__ */ jsx_runtime11.jsxs("div", {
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
              }),
              (mountDiff.conflicts ?? []).length > 0 && /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                role: "alert",
                className: "trove-banner",
                "data-tone": "error",
                children: [
                  "Mount path conflicts: ",
                  (mountDiff.conflicts ?? []).join(", ")
                ]
              })
            ]
          }) : /* @__PURE__ */ jsx_runtime11.jsx("span", {
            className: "trove-disabled-reason",
            children: "Run Live preview first to inspect directory path changes before confirming."
          }),
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              !mountDiff && /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                onClick: () => onIntent({ kind: "request_preview" }),
                children: "Preview mount diff"
              }),
              /* @__PURE__ */ jsx_runtime11.jsx(CapabilityButton, {
                allowed: mountDiff !== null && !snapshot.mount_changes_confirmed,
                disabledReason: snapshot.mount_changes_confirmed ? "Mount changes already confirmed" : "Preview mount diff before confirming",
                variant: "primary",
                "data-testid": "confirm-mount-changes-button",
                onClick: () => onIntent({
                  kind: "confirm_mount_changes",
                  ...snapshot.preview_proposed_mount_digest ? { proposed_digest: snapshot.preview_proposed_mount_digest } : {},
                  ...snapshot.base_version_digest ? { base_version_digest: snapshot.base_version_digest } : {}
                }),
                children: snapshot.mount_changes_confirmed ? "Mount changes confirmed" : "Confirm mount changes"
              })
            ]
          })
        ]
      }),
      phase.phase === "conflict" && (() => {
        const remoteVersion = normalizeItemVersion(phase.resolution.remote_version);
        const normalizedRemote = normalizeViewSpec(phase.resolution.current_remote.spec);
        const normalizedLocal = normalizeViewSpec(phase.resolution.local_draft);
        return /* @__PURE__ */ jsx_runtime11.jsxs("div", {
          className: "trove-conflict-panel",
          role: "alertdialog",
          "aria-label": "Optimistic concurrency conflict",
          "data-testid": "editor-conflict-panel",
          children: [
            /* @__PURE__ */ jsx_runtime11.jsx("strong", {
              children: "Save conflict — this view was modified elsewhere"
            }),
            /* @__PURE__ */ jsx_runtime11.jsxs("div", {
              className: "trove-disabled-reason",
              "data-testid": "conflict-remote-version",
              children: [
                "Remote version:",
                " ",
                remoteVersion.length > 0 ? remoteVersion.map((entry) => `${entry.peer_id}@${entry.counter}`).join(", ") : "unknown"
              ]
            }),
            /* @__PURE__ */ jsx_runtime11.jsxs("div", {
              className: "trove-conflict-compare",
              children: [
                /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                  className: "trove-conflict-column",
                  children: [
                    /* @__PURE__ */ jsx_runtime11.jsx("strong", {
                      children: "Remote version"
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                      children: [
                        "Name: ",
                        normalizedRemote.name
                      ]
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                      children: [
                        "Layout: ",
                        normalizedRemote.presentation.layout
                      ]
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                      children: [
                        "Groups: ",
                        normalizedRemote.query.groups.join(", ") || "None"
                      ]
                    })
                  ]
                }),
                /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                  className: "trove-conflict-column",
                  children: [
                    /* @__PURE__ */ jsx_runtime11.jsx("strong", {
                      children: "Your local draft"
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                      children: [
                        "Name: ",
                        normalizedLocal.name
                      ]
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                      children: [
                        "Layout: ",
                        normalizedLocal.presentation.layout
                      ]
                    }),
                    /* @__PURE__ */ jsx_runtime11.jsxs("div", {
                      children: [
                        "Groups: ",
                        normalizedLocal.query.groups.join(", ") || "None"
                      ]
                    })
                  ]
                })
              ]
            }),
            /* @__PURE__ */ jsx_runtime11.jsxs("div", {
              className: "trove-toolbar-group",
              children: [
                /* @__PURE__ */ jsx_runtime11.jsx("button", {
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
                /* @__PURE__ */ jsx_runtime11.jsx("button", {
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
                /* @__PURE__ */ jsx_runtime11.jsx("button", {
                  type: "button",
                  className: "trove-btn",
                  "data-testid": "conflict-save-as-button",
                  onClick: () => onIntent({ kind: "save_as", new_name: saveAsName }),
                  children: "Save As independent copy"
                })
              ]
            })
          ]
        });
      })(),
      /* @__PURE__ */ jsx_runtime11.jsxs("footer", {
        className: "trove-panel-toolbar",
        children: [
          /* @__PURE__ */ jsx_runtime11.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime11.jsx("input", {
                type: "text",
                className: "trove-input",
                "aria-label": "Save As name",
                value: saveAsName,
                "data-testid": "editor-save-as-input",
                onChange: (e) => setSaveAsName(e.target.value)
              }),
              /* @__PURE__ */ jsx_runtime11.jsx("button", {
                type: "button",
                className: "trove-btn",
                "data-testid": "editor-save-as-button",
                onClick: () => onIntent({ kind: "save_as", new_name: saveAsName }),
                children: "Save As"
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime11.jsx(CapabilityButton, {
            allowed: canSave,
            disabledReason: saveBlockedReason,
            variant: "primary",
            showReasonInline: !canSave,
            "data-testid": "editor-save-button",
            onClick: () => onIntent({ kind: "save", command_id: createCommandId() }),
            children: phase.phase === "saving" ? "Saving…" : "Save"
          })
        ]
      })
    ]
  });
}
// packages/panels/src/JobsActivityPanel.tsx
var jsx_runtime12 = __toESM(require_jsx_runtime(), 1);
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
    ...meter.eta_kind !== undefined ? { etaKind: meter.eta_kind } : {},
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
    ...target.status !== undefined ? { status: target.status } : {},
    phase: target.phase,
    unit: target.unit,
    completed: target.completed,
    total: target.total ?? null,
    totalKind: target.total_kind,
    percent: target.percent ?? null,
    ratePerSec: target.rate_per_sec ?? null,
    etaSeconds: target.eta_seconds ?? null,
    ...target.eta_kind !== undefined ? { etaKind: target.eta_kind } : {},
    etaBasis: target.eta_basis,
    waitingReason: target.waiting_reason,
    bytesRetried: target.bytes_retried,
    sealed: target.sealed,
    projected: target.projected,
    excluded: target.excluded,
    isStale: target.observation_stale,
    ...target.awaiting_durable_reconcile !== undefined ? { awaitingDurableReconcile: target.awaiting_durable_reconcile } : {},
    failureLabel: target.failure_label ?? null,
    stageMeters: target.stage_meters.map(mapStageMeter)
  };
}
function resolveJobActionFlag(primary, alias) {
  return alias !== undefined ? primary && alias : primary;
}
function jobRowToProgressSnapshot(job, canControlJobs = true, controlDisabledReason, hasRetryHandler = true) {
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
    ...job.progress.eta_kind !== undefined ? { etaKind: job.progress.eta_kind } : {},
    etaBasis: job.progress.eta_basis,
    ...job.progress.observation_status !== undefined ? { observationStatus: job.progress.observation_status } : {},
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
      canRetry: canControlJobs && supportsRetry && hasRetryHandler,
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
function JobsActivityPanel(props) {
  const {
    onIntent,
    connection,
    onOpenBatchWorks,
    onRecheckBatch,
    canRecheckBatch = true,
    recheckBatchDisabledReason,
    canOpenBatchWorks = true,
    openBatchDisabledReason,
    onRetryJob,
    onPauseJob,
    onResumeJob,
    onCancelJob,
    onViewJobBatch,
    canControlJobs = true,
    controlDisabledReason,
    compact = false,
    className
  } = props;
  const snapshot = useSnapshotInput(props);
  if (snapshot.availability?.available === false) {
    const unavailableReason = snapshot.availability.message ?? snapshot.last_error?.message ?? "Management activity is unavailable in the current mode.";
    const reasonCode = snapshot.availability.reason_code ?? "backend_unavailable";
    const unavailableBadge = reasonCode === "unauthorized" || connection?.phase === "unauthorized" ? "Unauthorized" : reasonCode === "disconnected" || connection?.phase === "offline" ? "Offline" : "Unavailable";
    return /* @__PURE__ */ jsx_runtime12.jsxs("section", {
      className: className ? `trove-panel ${className}` : "trove-panel",
      "aria-label": "Import jobs and activity",
      "data-testid": "jobs-activity-unavailable",
      "data-activity-available": "false",
      "data-unavailable-reason-code": reasonCode,
      children: [
        /* @__PURE__ */ jsx_runtime12.jsxs("header", {
          className: "trove-panel-toolbar",
          children: [
            /* @__PURE__ */ jsx_runtime12.jsxs("div", {
              className: "trove-toolbar-group",
              children: [
                /* @__PURE__ */ jsx_runtime12.jsx("h2", {
                  className: "trove-panel-title",
                  children: "Activity"
                }),
                /* @__PURE__ */ jsx_runtime12.jsx(StatusBadge, {
                  status: unavailableBadge
                })
              ]
            }),
            /* @__PURE__ */ jsx_runtime12.jsx("button", {
              type: "button",
              className: "trove-btn",
              disabled: true,
              "aria-disabled": "true",
              "data-testid": "activity-refresh-button",
              title: unavailableReason,
              children: "Refresh"
            })
          ]
        }),
        /* @__PURE__ */ jsx_runtime12.jsx("div", {
          className: "trove-empty-state",
          role: "status",
          "data-testid": "activity-unavailable-notice",
          children: unavailableReason
        })
      ]
    });
  }
  const hasStaleObservation = snapshot.jobs.some((job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected");
  const connectionDisconnected = connection !== null && connection !== undefined && connection.phase !== "connected" && connection.phase !== "connecting";
  const activeStatusFilter = snapshot.status_filter ?? null;
  const activeProviderFilter = snapshot.provider_filter ?? null;
  const activeOriginFilter = snapshot.origin_filter ?? null;
  const filterPresets = [
    { id: "all", label: "All", status: null, origin: null },
    { id: "capture", label: "Captures", status: null, origin: "capture" },
    { id: "subscription", label: "Subscriptions", status: null, origin: "subscription" },
    { id: "running", label: "Running", status: "running", origin: null },
    { id: "failed", label: "Failed", status: "failed", origin: null }
  ];
  return /* @__PURE__ */ jsx_runtime12.jsxs("section", {
    className: className ? `trove-panel ${className}` : "trove-panel",
    "aria-label": "Import jobs and activity",
    "data-testid": "jobs-activity-panel",
    children: [
      /* @__PURE__ */ jsx_runtime12.jsxs("header", {
        className: "trove-panel-toolbar",
        children: [
          /* @__PURE__ */ jsx_runtime12.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime12.jsx("h2", {
                className: "trove-panel-title",
                children: "Activity"
              }),
              /* @__PURE__ */ jsx_runtime12.jsxs("span", {
                className: "trove-badge",
                "data-tone": snapshot.badge.has_error ? "error" : "accent",
                children: [
                  snapshot.badge.active_count,
                  " active"
                ]
              }),
              connection && /* @__PURE__ */ jsx_runtime12.jsx(StatusBadge, {
                status: connectionPhaseToStatus(connection.phase)
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime12.jsx("button", {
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
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime12.jsx("div", {
        className: "trove-toolbar-group",
        role: "toolbar",
        "aria-label": "Filter jobs",
        "data-testid": "activity-filter-bar",
        children: filterPresets.map((preset) => {
          const isSelected = activeStatusFilter === preset.status && activeOriginFilter === preset.origin;
          return /* @__PURE__ */ jsx_runtime12.jsx("button", {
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
      (hasStaleObservation || connectionDisconnected) && /* @__PURE__ */ jsx_runtime12.jsx("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "activity-disconnect-banner",
        children: /* @__PURE__ */ jsx_runtime12.jsx("span", {
          children: "Live job observation is disconnected or stale — ETA countdowns are paused until fresh samples arrive."
        })
      }),
      snapshot.last_error && /* @__PURE__ */ jsx_runtime12.jsxs("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        children: [
          /* @__PURE__ */ jsx_runtime12.jsx("span", {
            children: snapshot.last_error.message
          }),
          snapshot.last_error.error_id && /* @__PURE__ */ jsx_runtime12.jsx("span", {
            className: "trove-error-id",
            children: snapshot.last_error.error_id
          })
        ]
      }),
      snapshot.view_this_batch && /* @__PURE__ */ jsx_runtime12.jsx(BatchSummaryCard, {
        batch: snapshot.view_this_batch,
        onClose: () => onIntent({ kind: "close_view_this_batch" }),
        onRecheck: onRecheckBatch ?? (() => onIntent({ kind: "recheck_batch_local_visibility" })),
        onLoadMore: () => onIntent({ kind: "load_next_batch_results_page" }),
        canRecheck: canRecheckBatch,
        ...recheckBatchDisabledReason !== undefined ? { recheckDisabledReason: recheckBatchDisabledReason } : {},
        canOpenBatchWorks,
        ...openBatchDisabledReason !== undefined ? { openBatchDisabledReason } : {},
        ...onOpenBatchWorks ? { onOpenBatchWorks } : {}
      }),
      snapshot.jobs.length === 0 ? /* @__PURE__ */ jsx_runtime12.jsx(EmptyState, {
        kind: "empty",
        title: "No jobs yet",
        description: "Import jobs and subscription runs for this workspace appear here."
      }) : /* @__PURE__ */ jsx_runtime12.jsx("div", {
        style: { display: "flex", flexDirection: "column", gap: "8px" },
        children: snapshot.jobs.map((job) => {
          const supportsPause = resolveJobActionFlag(job.supports_pause, job.can_pause);
          const supportsResume = resolveJobActionFlag(job.supports_resume, job.can_resume);
          const supportsCancel = resolveJobActionFlag(job.supports_cancel, job.can_cancel);
          const supportsRetry = resolveJobActionFlag(job.supports_retry, job.can_retry);
          return /* @__PURE__ */ jsx_runtime12.jsx(ProgressRow, {
            snapshot: jobRowToProgressSnapshot(job, canControlJobs, controlDisabledReason, Boolean(onRetryJob)),
            expanded: job.expanded,
            compact,
            onToggleExpand: (expanded) => onIntent({
              kind: "set_job_expanded",
              run_command_id: job.run_command_id,
              expanded
            }),
            onLoadMoreTargets: () => onIntent({ kind: "load_more_targets", run_command_id: job.run_command_id }),
            ...supportsPause ? {
              onPause: () => onPauseJob ? onPauseJob(job) : onIntent({ kind: "pause_job", run_command_id: job.run_command_id })
            } : {},
            ...supportsResume ? {
              onResume: () => onResumeJob ? onResumeJob(job) : onIntent({ kind: "resume_job", run_command_id: job.run_command_id })
            } : {},
            ...supportsCancel ? {
              onCancel: () => onCancelJob ? onCancelJob(job) : onIntent({ kind: "cancel_job", run_command_id: job.run_command_id })
            } : {},
            ...supportsRetry && onRetryJob ? {
              onRetry: () => onRetryJob(job)
            } : {},
            onViewBatch: () => onViewJobBatch ? onViewJobBatch(job) : onIntent({ kind: "open_view_this_batch", run_command_id: job.run_command_id })
          }, `${job.node_id}::${job.workspace_id}::${job.namespace}::${job.run_command_id}`);
        })
      }),
      snapshot.has_more && /* @__PURE__ */ jsx_runtime12.jsx("button", {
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
// packages/panels/src/SubscriptionsPanel.tsx
var import_react12 = __toESM(require_react(), 1);
// packages/panels/src/RoutesPanel.tsx
var import_react13 = __toESM(require_react(), 1);
// packages/panels/src/MediaStagePanel.tsx
var import_react14 = __toESM(require_react(), 1);
// packages/panels/src/WorkspaceShell.tsx
var import_react15 = __toESM(require_react(), 1);
// packages/panels/src/RatingWorkspacePanel.tsx
var import_react16 = __toESM(require_react(), 1);
var jsx_runtime13 = __toESM(require_jsx_runtime(), 1);
function isStoreAdapter(value) {
  return typeof value === "object" && value !== null && "getSnapshot" in value && "subscribe" in value && typeof value.getSnapshot === "function" && typeof value.subscribe === "function";
}
function toSnapshotProps(value) {
  return isStoreAdapter(value) ? { store: value } : { snapshot: value };
}
function latestSyncStatus(connection) {
  if (!connection)
    return;
  const commits = Object.values(connection.sync_commits);
  if (commits.length > 0) {
    commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
    const newest = commits[0];
    if (newest) {
      return syncCommitStateToStatus(newest.state.state);
    }
  }
  return connectionPhaseToStatus(connection.phase);
}
var FILTER_OPTIONS = [
  { id: "all", label: "All" },
  { id: "unrated", label: "Unrated" },
  { id: "rated", label: "Rated" },
  { id: "min_4_stars", label: "4★+" }
];
function RatingWorkspacePanel({
  view,
  inspector,
  actions,
  activity,
  connection = null,
  editor = null,
  onViewIntent,
  onInspectorIntent,
  onActionIntent,
  onActivityIntent,
  onEditorIntent,
  activeRatingFilter = "all",
  onRatingFilterChange,
  onRateWork,
  onClearWorkRating,
  onOpenMedia,
  onOpenMember,
  onReloadConflict,
  onOpenBatchWorks,
  onRetryJob,
  onOpenViewEditor,
  canWriteRating = true,
  writeDisabledReason,
  canControlJobs = true,
  controlDisabledReason,
  toolbarActions,
  onRunToolbarAction,
  compact = false,
  defaultShowActivity = true,
  className
}) {
  const [showActivity, setShowActivity] = import_react16.useState(defaultShowActivity);
  const connectionSnapshot = useSnapshotInput(connection === null ? { snapshot: null } : toSnapshotProps(connection));
  const activitySnapshot = useSnapshotInput(toSnapshotProps(activity));
  const syncStatus = latestSyncStatus(connectionSnapshot);
  return /* @__PURE__ */ jsx_runtime13.jsxs("div", {
    className: className ? `trove-panel ${className}` : "trove-panel",
    "data-testid": "rating-workspace-panel",
    "data-compact": compact ? "true" : "false",
    children: [
      /* @__PURE__ */ jsx_runtime13.jsxs("header", {
        className: "trove-panel-toolbar",
        children: [
          /* @__PURE__ */ jsx_runtime13.jsx("div", {
            className: "trove-toolbar-group",
            role: "tablist",
            "aria-label": "Rating filter",
            children: FILTER_OPTIONS.map((opt) => /* @__PURE__ */ jsx_runtime13.jsx("button", {
              type: "button",
              role: "tab",
              "aria-selected": activeRatingFilter === opt.id,
              className: activeRatingFilter === opt.id ? "trove-btn trove-btn-primary" : "trove-btn",
              "data-rating-filter": opt.id,
              onClick: () => onRatingFilterChange?.(opt.id),
              children: opt.label
            }, opt.id))
          }),
          /* @__PURE__ */ jsx_runtime13.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              connectionSnapshot && /* @__PURE__ */ jsx_runtime13.jsx(StatusBadge, {
                status: connectionPhaseToStatus(connectionSnapshot.phase)
              }),
              !canWriteRating && writeDisabledReason && /* @__PURE__ */ jsx_runtime13.jsx("span", {
                className: "trove-disabled-reason",
                "data-testid": "workspace-readonly-reason",
                children: writeDisabledReason
              }),
              /* @__PURE__ */ jsx_runtime13.jsxs("button", {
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
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime13.jsx(ActionBarPanel, {
        ...toSnapshotProps(actions),
        onIntent: onActionIntent,
        ...toolbarActions ? { actions: toolbarActions } : {},
        ...onRunToolbarAction ? { onRunAction: onRunToolbarAction } : {},
        ...onReloadConflict ? { onReloadConflict } : {},
        ...syncStatus ? { syncStatus } : {}
      }),
      editor && onEditorIntent && /* @__PURE__ */ jsx_runtime13.jsx(ViewEditorPanel, {
        ...toSnapshotProps(editor),
        onIntent: onEditorIntent
      }),
      /* @__PURE__ */ jsx_runtime13.jsxs("div", {
        className: "trove-rating-workspace",
        "data-compact": compact ? "true" : "false",
        children: [
          /* @__PURE__ */ jsx_runtime13.jsx(ViewBrowserPanel, {
            ...toSnapshotProps(view),
            onIntent: onViewIntent,
            canRate: canWriteRating,
            ...writeDisabledReason !== undefined ? { rateDisabledReason: writeDisabledReason } : {},
            onRateRow: (row, stars) => {
              if (row.work_id)
                onRateWork?.(row.work_id, stars);
            },
            onClearRowRating: (row) => {
              if (row.work_id)
                onClearWorkRating?.(row.work_id);
            },
            ...onOpenMedia ? { onOpenMedia } : {},
            ...onOpenViewEditor ? { onOpenViewEditor } : {}
          }),
          /* @__PURE__ */ jsx_runtime13.jsx(InspectorPanel, {
            ...toSnapshotProps(inspector),
            onIntent: onInspectorIntent,
            ...onRateWork ? { onRateWork } : {},
            ...onClearWorkRating ? { onClearWorkRating } : {},
            ...onOpenMember ? { onOpenMember } : {},
            canWriteRating,
            ...writeDisabledReason !== undefined ? { writeDisabledReason } : {}
          })
        ]
      }),
      showActivity && /* @__PURE__ */ jsx_runtime13.jsx(JobsActivityPanel, {
        snapshot: activitySnapshot,
        onIntent: onActivityIntent,
        connection: connectionSnapshot,
        ...onOpenBatchWorks ? { onOpenBatchWorks } : {},
        ...onRetryJob ? { onRetryJob } : {},
        canControlJobs,
        ...controlDisabledReason !== undefined ? { controlDisabledReason } : {},
        compact
      })
    ]
  });
}
// browser-helper/extension/uuidv7.js
function uuidv7() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  const view = new DataView(bytes.buffer);
  const milliseconds = Date.now();
  view.setUint32(0, Math.floor(milliseconds / 65536));
  view.setUint16(4, milliseconds % 65536);
  view.setUint8(6, view.getUint8(6) & 15 | 112);
  view.setUint8(8, view.getUint8(8) & 63 | 128);
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

// browser-helper/extension/panel-bridge.js
var PANEL_SYNC_PORT_NAME = "trove-panel-sync";
var MAX_PENDING_UI_RECEIPTS = 64;
var MAX_TERMINAL_JOB_CACHE = 256;
var MAX_BRIDGE_JOB_TARGETS = 64;
var TARGET_KEY_HEX_RE = /^[0-9a-f]{64}$/;
var MAX_RETIRED_OBSERVATION_IDS = 64;
var JOB_OBSERVATION_GUARDS = new WeakMap;
var TARGET_OBSERVATION_GUARDS = new WeakMap;
var JOB_PAGINATION_STATES = new WeakMap;
function isValidTargetKeyCursor(value) {
  return typeof value === "string" && TARGET_KEY_HEX_RE.test(value);
}
function freezeSortedTargetsMap(mapObj) {
  const keys = Object.keys(mapObj);
  keys.sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
  const sorted = {};
  for (const key of keys) {
    sorted[key] = mapObj[key];
  }
  return Object.freeze(sorted);
}
var NATIVE_ACTION_REQUIRED_CAPABILITY = Object.freeze({
  query_library_works: "library_panel",
  set_work_rating: "library_panel",
  clear_work_rating: "library_panel",
  get_command_receipt: "command_receipts",
  get_job_results: "job_results",
  recheck_batch_visibility: "job_results"
});
function formatJobTargetKey(nodeId, runCommandId) {
  return `${String(nodeId ?? "")}::${String(runCommandId ?? "")}`;
}
function formatJobIdentityKey({
  node_id = "local",
  workspace_id = "default",
  namespace = "import",
  run_command_id = ""
} = {}) {
  return `${String(node_id || "local")}::${String(workspace_id || "default")}::${String(namespace || "import")}::${String(run_command_id ?? "")}`;
}
function resolveNativeRpcCapabilities(state, helloCapabilities = null) {
  const sources = [
    state?.connection?.capabilities,
    state?.capabilities,
    helloCapabilities
  ];
  const resolveFlag = (flag) => {
    for (const src of sources) {
      if (src && typeof src === "object" && Object.hasOwn(src, flag) && typeof src[flag] === "boolean") {
        return src[flag] === true;
      }
    }
    return false;
  };
  return Object.freeze({
    library_panel: resolveFlag("library_panel"),
    command_receipts: resolveFlag("command_receipts"),
    job_results: resolveFlag("job_results")
  });
}
var TERMINAL_JOB_STATES = new Set(["completed", "succeeded", "failed", "cancelled"]);
var ACTIVE_JOB_STATES = new Set(["pending", "running", "draining"]);
var VALID_TOTAL_KINDS = new Set(["unknown", "exact", "estimated"]);
var VALID_ETA_KINDS = new Set([
  "exact",
  "estimated",
  "unknown",
  "estimating",
  "stalled",
  "paused",
  "queued",
  "backoff",
  "disconnected",
  "reused",
  "done"
]);
var VALID_WAITING_REASONS = new Set([
  "none",
  "queued",
  "paused",
  "backoff",
  "stalled",
  "reused",
  "disconnected",
  "estimating"
]);
var VALID_RATING_FILTERS = new Set(["all", "unrated", "rated", "min_4_stars"]);
var TRANSPORT_UNCERTAIN_CODES = new Set([
  "host_unavailable",
  "node_offline",
  "unconfirmed",
  "deadline_exceeded",
  "channel_closed",
  "outcome_unknown",
  "unavailable"
]);
function createSnapshotStore(initial) {
  let current = initial;
  const listeners = new Set;
  const emit = () => {
    for (const listener of Array.from(listeners)) {
      listener();
    }
  };
  return {
    getSnapshot: () => current,
    getServerSnapshot: () => current,
    subscribe: (listener) => {
      listeners.add(listener);
      let active = true;
      return () => {
        if (!active)
          return;
        active = false;
        listeners.delete(listener);
      };
    },
    setSnapshot: (next) => {
      if (Object.is(current, next))
        return;
      current = next;
      emit();
    },
    updateSnapshot: (updater) => {
      const next = updater(current);
      if (Object.is(current, next))
        return;
      current = next;
      emit();
    },
    listenerCount: () => listeners.size
  };
}
function normalizeVersionFrontier(version) {
  if (!Array.isArray(version) || version.length === 0)
    return [];
  const normalized = [];
  for (const entry of version) {
    if (!entry || typeof entry !== "object")
      continue;
    const rawPeer = entry.peer_id;
    let peerId;
    if (typeof rawPeer === "string" && /^\d+$/.test(rawPeer)) {
      peerId = rawPeer;
    } else if (typeof rawPeer === "bigint" && rawPeer >= 0n) {
      peerId = rawPeer.toString(10);
    } else if (typeof rawPeer === "number" && Number.isSafeInteger(rawPeer) && rawPeer >= 0) {
      peerId = String(rawPeer);
    } else {
      continue;
    }
    const counter = Number.isSafeInteger(entry.counter) && entry.counter >= 0 ? entry.counter : 0;
    normalized.push(Object.freeze({ peer_id: peerId, counter }));
  }
  return Object.freeze(normalized);
}
function versionFrontierToMap(version) {
  const normalized = normalizeVersionFrontier(version);
  const map = new Map;
  for (const entry of normalized) {
    const prev = map.get(entry.peer_id) ?? -1;
    if (entry.counter > prev) {
      map.set(entry.peer_id, entry.counter);
    }
  }
  return map;
}
function versionFrontiersEqual(a, b) {
  const mapA = versionFrontierToMap(a);
  const mapB = versionFrontierToMap(b);
  if (mapA.size !== mapB.size)
    return false;
  for (const [peer, counter] of mapA.entries()) {
    if (mapB.get(peer) !== counter)
      return false;
  }
  return true;
}
function versionFrontierStrictlyDominates(candidate, current) {
  const candMap = versionFrontierToMap(candidate);
  if (candMap.size === 0)
    return false;
  const currMap = versionFrontierToMap(current);
  for (const [peer, currCounter] of currMap.entries()) {
    const candCounter = candMap.get(peer);
    if (candCounter === undefined || candCounter < currCounter) {
      return false;
    }
  }
  for (const [peer, candCounter] of candMap.entries()) {
    const currCounter = currMap.get(peer);
    if (currCounter === undefined ? candCounter > 0 : candCounter > currCounter) {
      return true;
    }
  }
  return false;
}
function finiteNonNegative(value) {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}
function firstSafeInteger(...values) {
  for (const value of values) {
    if (Number.isSafeInteger(value))
      return value;
  }
  return null;
}
function normalizeJobState(rawState) {
  switch (rawState) {
    case "pending":
      return "pending";
    case "running":
      return "running";
    case "draining":
      return "draining";
    case "paused":
      return "paused";
    case "completed":
    case "succeeded":
      return "succeeded";
    case "cancelled":
      return "cancelled";
    case "failed":
      return "failed";
    default:
      return "unobserved";
  }
}
function isTerminalState(state) {
  return TERMINAL_JOB_STATES.has(state);
}
function normalizeRawEtaKind(rawEtaKind) {
  return typeof rawEtaKind === "string" && VALID_ETA_KINDS.has(rawEtaKind) ? rawEtaKind : null;
}
function normalizeWaitingReason(rawReason, rawEtaKind, state, stale, disconnected) {
  if (isTerminalState(state))
    return "none";
  if (disconnected)
    return "disconnected";
  if (typeof rawReason === "string" && VALID_WAITING_REASONS.has(rawReason) && rawReason !== "none") {
    if (stale && rawReason !== "disconnected")
      return "disconnected";
    return rawReason;
  }
  if (stale)
    return "disconnected";
  const etaKind = normalizeRawEtaKind(rawEtaKind);
  if (etaKind && VALID_WAITING_REASONS.has(etaKind) && etaKind !== "none") {
    return etaKind;
  }
  if (typeof rawReason === "string" && VALID_WAITING_REASONS.has(rawReason)) {
    return rawReason;
  }
  if (state === "paused")
    return "paused";
  if (state === "pending")
    return "queued";
  return "none";
}
function normalizeEtaKind(rawEtaKind, { state, waitingReason, stale, disconnected, totalKind, etaSeconds }) {
  const validRaw = normalizeRawEtaKind(rawEtaKind);
  if (isTerminalState(state)) {
    if (state === "succeeded" || validRaw === "done")
      return "done";
    return "unknown";
  }
  if (disconnected || stale || waitingReason === "disconnected") {
    return "disconnected";
  }
  if (validRaw) {
    return validRaw;
  }
  if (waitingReason === "stalled")
    return "stalled";
  if (waitingReason === "paused" || state === "paused")
    return "paused";
  if (waitingReason === "queued" || state === "pending")
    return "queued";
  if (waitingReason === "backoff")
    return "backoff";
  if (waitingReason === "reused")
    return "reused";
  if (waitingReason === "estimating")
    return "estimating";
  if (etaSeconds !== null && etaSeconds !== undefined) {
    return totalKind === "estimated" ? "estimated" : "exact";
  }
  return "unknown";
}
function isRateStopped({ stale, disconnected, terminal, waitingReason, etaKind }) {
  return Boolean(stale || disconnected || terminal || waitingReason === "disconnected" || waitingReason === "paused" || waitingReason === "queued" || waitingReason === "backoff" || waitingReason === "reused" || etaKind === "disconnected" || etaKind === "paused" || etaKind === "queued" || etaKind === "backoff" || etaKind === "reused" || etaKind === "done");
}
function isEtaStopped({ stopRate, waitingReason, etaKind }) {
  return Boolean(stopRate || waitingReason === "stalled" || waitingReason === "estimating" || etaKind === "stalled" || etaKind === "estimating" || etaKind === "unknown");
}
function normalizeTotalKind(rawKind, total, estimatedFlag) {
  if (typeof rawKind === "string" && VALID_TOTAL_KINDS.has(rawKind)) {
    return rawKind;
  }
  if (total === null || total === undefined)
    return "unknown";
  return estimatedFlag ? "estimated" : "exact";
}
function isTargetExplicitlyNonTerminal(status) {
  return status === "running" || status === "draining" || status === "pending" || status === "paused";
}
function isTargetTerminal(target) {
  if (!target || typeof target !== "object")
    return false;
  const status = normalizeJobState(target.status);
  if (isTerminalState(status))
    return true;
  if (isTargetExplicitlyNonTerminal(status))
    return false;
  return target.eta_kind === "done" || target.phase === "done" || target.phase === "failed" || target.phase === "cancelled";
}
function isTargetQueued(target) {
  if (!target || typeof target !== "object")
    return false;
  const status = normalizeJobState(target.status);
  return status === "pending" || target.phase === "queued" || target.waiting_reason === "queued" || target.eta_kind === "queued";
}
function isTargetActive(target) {
  return Boolean(target && typeof target === "object" && !isTargetTerminal(target) && !isTargetQueued(target));
}
function emptyObservationGuard() {
  return {
    active: null,
    retiredIds: new Set,
    retiredOrder: [],
    idBindings: new Map
  };
}
function cloneObservationGuard(guard) {
  if (!guard)
    return emptyObservationGuard();
  return {
    active: guard.active ? { ...guard.active } : null,
    retiredIds: new Set(guard.retiredIds),
    retiredOrder: [...guard.retiredOrder],
    idBindings: new Map(Array.from(guard.idBindings.entries(), ([k, v]) => [k, { ...v }]))
  };
}
function seedObservationGuardFromWatermark(watermark) {
  const guard = emptyObservationGuard();
  if (!watermark || typeof watermark !== "object")
    return guard;
  const hasLive = Number.isSafeInteger(watermark.sequence) && watermark.sequence > 0 || typeof watermark.observation_id === "string" && watermark.observation_id.length > 0 || Number.isSafeInteger(watermark.generation) && watermark.generation > 1 || Number.isSafeInteger(watermark.attempt) && watermark.attempt > 1;
  if (!hasLive)
    return guard;
  const active = {
    attempt: Number.isSafeInteger(watermark.attempt) && watermark.attempt > 0 ? watermark.attempt : 1,
    generation: Number.isSafeInteger(watermark.generation) && watermark.generation > 0 ? watermark.generation : 1,
    sequence: Number.isSafeInteger(watermark.sequence) && watermark.sequence >= 0 ? watermark.sequence : 0,
    stage_instance: Number.isSafeInteger(watermark.stage_instance) ? watermark.stage_instance : 0,
    observation_id: typeof watermark.observation_id === "string" ? watermark.observation_id : ""
  };
  guard.active = active;
  if (active.observation_id) {
    guard.idBindings.set(active.observation_id, {
      generation: active.generation,
      attempt: active.attempt
    });
  }
  return guard;
}
function getJobObservationGuard(row) {
  if (!row || typeof row !== "object")
    return emptyObservationGuard();
  const existing = JOB_OBSERVATION_GUARDS.get(row);
  if (existing)
    return existing;
  return seedObservationGuardFromWatermark(row.progress?.watermark);
}
function copyJobObservationGuard(fromRow, toRow) {
  if (!fromRow || !toRow || fromRow === toRow)
    return toRow;
  const guard = JOB_OBSERVATION_GUARDS.get(fromRow);
  if (guard) {
    JOB_OBSERVATION_GUARDS.set(toRow, guard);
  }
  return toRow;
}
function copyJobMeta(fromRow, toRow) {
  if (!fromRow || !toRow || fromRow === toRow)
    return toRow;
  copyJobObservationGuard(fromRow, toRow);
  const pagination = JOB_PAGINATION_STATES.get(fromRow);
  if (pagination) {
    JOB_PAGINATION_STATES.set(toRow, pagination);
  }
  return toRow;
}
function getTargetObservationGuard(target) {
  if (!target || typeof target !== "object")
    return emptyObservationGuard();
  const existing = TARGET_OBSERVATION_GUARDS.get(target);
  if (existing)
    return existing;
  return seedObservationGuardFromWatermark(target.watermark);
}
function copyTargetObservationGuard(fromTarget, toTarget) {
  if (!fromTarget || !toTarget || fromTarget === toTarget)
    return toTarget;
  const guard = TARGET_OBSERVATION_GUARDS.get(fromTarget);
  if (guard) {
    TARGET_OBSERVATION_GUARDS.set(toTarget, guard);
  }
  return toTarget;
}
function retireObservationId(guard, obsId) {
  if (!obsId || guard.retiredIds.has(obsId))
    return;
  guard.retiredIds.add(obsId);
  guard.retiredOrder.push(obsId);
  while (guard.retiredOrder.length > MAX_RETIRED_OBSERVATION_IDS) {
    const evicted = guard.retiredOrder.shift();
    if (evicted !== undefined) {
      guard.retiredIds.delete(evicted);
      guard.idBindings.delete(evicted);
    }
  }
}
function bindObservationId(guard, obsId, generation, attempt) {
  if (!obsId || guard.idBindings.has(obsId))
    return;
  guard.idBindings.set(obsId, { generation, attempt });
}
function evaluateObservationWatermark(prevGuard, incoming) {
  const nextGuard = cloneObservationGuard(prevGuard);
  const obsId = typeof incoming?.observation_id === "string" ? incoming.observation_id : "";
  if (obsId && nextGuard.retiredIds.has(obsId)) {
    return { accepted: false, guard: prevGuard };
  }
  if (obsId && nextGuard.idBindings.has(obsId)) {
    const bound = nextGuard.idBindings.get(obsId);
    if (bound.generation !== incoming.generation || bound.attempt !== incoming.attempt) {
      return { accepted: false, guard: prevGuard };
    }
  }
  const current = nextGuard.active;
  if (current) {
    if (incoming.generation < current.generation) {
      return { accepted: false, guard: prevGuard };
    }
    if (incoming.generation > current.generation) {
      if (current.observation_id && current.observation_id !== obsId) {
        retireObservationId(nextGuard, current.observation_id);
      }
      bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
      nextGuard.active = { ...incoming, observation_id: obsId };
      return { accepted: true, guard: nextGuard };
    }
    if (incoming.attempt > 0 && incoming.attempt < current.attempt) {
      return { accepted: false, guard: prevGuard };
    }
    if (incoming.attempt > current.attempt) {
      if (current.observation_id && current.observation_id !== obsId) {
        retireObservationId(nextGuard, current.observation_id);
      }
      bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
      nextGuard.active = { ...incoming, observation_id: obsId };
      return { accepted: true, guard: nextGuard };
    }
    if (obsId === current.observation_id) {
      if (incoming.sequence < current.sequence) {
        return { accepted: false, guard: prevGuard };
      }
      nextGuard.active = { ...incoming, observation_id: obsId };
      return { accepted: true, guard: nextGuard };
    }
    if (!obsId && current.observation_id) {
      return { accepted: false, guard: prevGuard };
    }
    if (current.observation_id) {
      retireObservationId(nextGuard, current.observation_id);
    }
    bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
    nextGuard.active = { ...incoming, observation_id: obsId };
    return { accepted: true, guard: nextGuard };
  }
  bindObservationId(nextGuard, obsId, incoming.generation, incoming.attempt);
  nextGuard.active = { ...incoming, observation_id: obsId };
  return { accepted: true, guard: nextGuard };
}
function markStageMeterStale(meter, reason) {
  const etaKind = reason === "disconnected" ? "disconnected" : normalizeRawEtaKind(reason) ?? "disconnected";
  return Object.freeze({
    ...meter,
    waiting_reason: reason,
    eta_kind: etaKind,
    rate_per_sec: null,
    eta_seconds: null
  });
}
function markTargetStale(target, reason) {
  if (isTargetTerminal(target)) {
    return target;
  }
  const etaKind = reason === "disconnected" ? "disconnected" : normalizeRawEtaKind(reason) ?? "disconnected";
  const stageMeters = Array.isArray(target.stage_meters) ? target.stage_meters.map((m) => markStageMeterStale(m, reason)) : [];
  const nextTarget = Object.freeze({
    ...target,
    observation_stale: true,
    waiting_reason: reason,
    eta_kind: etaKind,
    rate_per_sec: null,
    eta_seconds: null,
    stage_meters: Object.freeze(stageMeters)
  });
  return copyTargetObservationGuard(target, nextTarget);
}
function reconcileStageMeterTerminal(meter, terminalState) {
  const isSuccess = terminalState === "succeeded";
  const total = finiteNonNegative(meter?.total);
  const completed = isSuccess && total !== null ? Math.max(finiteNonNegative(meter?.completed) ?? 0, total) : finiteNonNegative(meter?.completed) ?? 0;
  const totalKind = meter?.total_kind ?? "unknown";
  return Object.freeze({
    ...meter,
    completed,
    percent: totalKind === "unknown" ? null : isSuccess ? 100 : finiteNonNegative(meter?.percent),
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: isSuccess ? "done" : "unknown",
    waiting_reason: "none"
  });
}
function reconcileTargetToTerminal(target, terminalState = "succeeded") {
  const resolvedState = isTerminalState(terminalState) ? terminalState : "succeeded";
  const isSuccess = resolvedState === "succeeded";
  const total = finiteNonNegative(target?.total);
  const completed = isSuccess && total !== null ? Math.max(finiteNonNegative(target?.completed) ?? 0, total) : finiteNonNegative(target?.completed) ?? 0;
  const totalKind = target?.total_kind ?? "unknown";
  const stageMeters = Array.isArray(target?.stage_meters) ? target.stage_meters.map((m) => reconcileStageMeterTerminal(m, resolvedState)) : [];
  const nextTarget = Object.freeze({
    ...target,
    status: resolvedState,
    phase: isSuccess ? "done" : resolvedState,
    completed,
    percent: totalKind === "unknown" ? null : isSuccess ? 100 : finiteNonNegative(target?.percent),
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: isSuccess ? "done" : "unknown",
    waiting_reason: "none",
    sealed: Boolean(target?.sealed),
    observation_stale: false,
    stage_meters: Object.freeze(stageMeters)
  });
  return copyTargetObservationGuard(target, nextTarget);
}
function reconcileDepartedActiveTarget(target) {
  const stageMeters = Array.isArray(target?.stage_meters) ? target.stage_meters.map((m) => Object.freeze({
    ...m,
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "unknown",
    waiting_reason: "none"
  })) : [];
  const nextTarget = Object.freeze({
    ...target,
    status: "unobserved",
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: "unknown",
    waiting_reason: "none",
    observation_stale: false,
    stage_meters: Object.freeze(stageMeters)
  });
  return copyTargetObservationGuard(target, nextTarget);
}
function reconcileTargetToPaused(target, stale) {
  const waitingReason = stale ? "disconnected" : "paused";
  const etaKind = stale ? "disconnected" : "paused";
  const stageMeters = Array.isArray(target?.stage_meters) ? target.stage_meters.map((m) => Object.freeze({
    ...m,
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: etaKind,
    waiting_reason: waitingReason
  })) : [];
  const nextTarget = Object.freeze({
    ...target,
    status: "paused",
    phase: target?.phase === "queued" ? "queued" : "paused",
    rate_per_sec: null,
    eta_seconds: null,
    eta_kind: etaKind,
    waiting_reason: waitingReason,
    observation_stale: Boolean(stale),
    stage_meters: Object.freeze(stageMeters)
  });
  return copyTargetObservationGuard(target, nextTarget);
}
function reconcileTargetToStalled(target, zeroRate = null) {
  const stageMeters = Array.isArray(target?.stage_meters) ? target.stage_meters.map((m) => Object.freeze({
    ...m,
    rate_per_sec: zeroRate,
    eta_seconds: null,
    eta_kind: "stalled",
    waiting_reason: "stalled"
  })) : [];
  const nextTarget = Object.freeze({
    ...target,
    rate_per_sec: zeroRate,
    eta_seconds: null,
    eta_kind: "stalled",
    waiting_reason: "stalled",
    observation_stale: false,
    stage_meters: Object.freeze(stageMeters)
  });
  return copyTargetObservationGuard(target, nextTarget);
}
function markBridgeStateJobsStale(state, reason = "disconnected", atMs = Date.now()) {
  const base = state && typeof state === "object" ? state : {};
  const rawJobs = Array.isArray(base.jobs) ? base.jobs : [];
  const staleEtaKind = reason === "disconnected" ? "disconnected" : normalizeRawEtaKind(reason) ?? "disconnected";
  const nextJobs = rawJobs.map((job) => {
    if (!job || typeof job !== "object")
      return job;
    const stateValue = normalizeJobState(job.state ?? job.progress?.state);
    if (isTerminalState(stateValue))
      return job;
    const rawProgress = job.progress && typeof job.progress === "object" ? job.progress : {};
    const stageMeters = Array.isArray(rawProgress.stage_meters) ? rawProgress.stage_meters.map((m) => markStageMeterStale(m, reason)) : undefined;
    let targets = job.targets;
    if (Array.isArray(job.targets)) {
      targets = job.targets.map((t) => t && typeof t === "object" ? markTargetStale(t, reason) : t);
    } else if (job.targets && typeof job.targets === "object") {
      targets = Object.fromEntries(Object.entries(job.targets).map(([k, t]) => [
        k,
        t && typeof t === "object" ? markTargetStale(t, reason) : t
      ]));
    }
    return {
      ...job,
      observation_stale: true,
      waiting_reason: reason,
      speed_bps: null,
      rate_per_sec: null,
      eta_seconds: null,
      eta_kind: staleEtaKind,
      ...targets !== undefined ? { targets } : {},
      progress: {
        ...rawProgress,
        observation_stale: true,
        waiting_reason: reason,
        rate_per_sec: null,
        eta_seconds: null,
        eta_kind: staleEtaKind,
        ...stageMeters !== undefined ? { stage_meters: stageMeters } : {}
      }
    };
  });
  return {
    ...base,
    host_connected: false,
    observation_stale: true,
    disconnected_at_ms: atMs,
    ...base.connection && typeof base.connection === "object" ? { connection: { ...base.connection, phase: "offline" } } : {},
    jobs: nextJobs
  };
}
function projectStageMeter(rawMeter, { stale, disconnected, terminal, parentState = "running" }) {
  const total = finiteNonNegative(rawMeter?.total);
  const totalKind = normalizeTotalKind(rawMeter?.total_kind, total, Boolean(rawMeter?.estimated));
  const rawEtaKind = normalizeRawEtaKind(rawMeter?.eta_kind);
  const effectiveState = terminal ? parentState : "running";
  const meterDisconnected = !terminal && (disconnected || rawEtaKind === "disconnected" || rawMeter?.waiting_reason === "disconnected");
  const meterStale = !terminal && (stale || meterDisconnected);
  const waitingReason = normalizeWaitingReason(rawMeter?.waiting_reason, rawEtaKind, effectiveState, meterStale, meterDisconnected);
  const stopRate = isRateStopped({
    stale: meterStale,
    disconnected: meterDisconnected,
    terminal,
    waitingReason,
    etaKind: rawEtaKind
  });
  const stopEta = isEtaStopped({
    stopRate,
    waitingReason,
    etaKind: rawEtaKind
  });
  const ratePerSec = stopRate ? null : finiteNonNegative(rawMeter?.rate_per_sec);
  const etaSeconds = stopEta ? null : finiteNonNegative(rawMeter?.eta_seconds);
  const etaKind = normalizeEtaKind(rawEtaKind, {
    state: effectiveState,
    waitingReason,
    stale: meterStale,
    disconnected: meterDisconnected,
    totalKind,
    etaSeconds
  });
  return Object.freeze({
    phase: typeof rawMeter?.phase === "string" && rawMeter.phase ? rawMeter.phase : "transfer",
    unit: typeof rawMeter?.unit === "string" && rawMeter.unit ? rawMeter.unit : "bytes",
    stage_instance: Number.isSafeInteger(rawMeter?.stage_instance) ? rawMeter.stage_instance : 0,
    completed: finiteNonNegative(rawMeter?.completed) ?? 0,
    total,
    total_kind: totalKind,
    percent: totalKind === "unknown" ? null : finiteNonNegative(rawMeter?.percent),
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: typeof rawMeter?.eta_basis === "string" && rawMeter.eta_basis ? rawMeter.eta_basis : "stage",
    waiting_reason: waitingReason,
    bytes_retried: finiteNonNegative(rawMeter?.bytes_retried) ?? 0
  });
}
function projectTargetRow(rawTarget, fallbackKey, {
  parentStale,
  disconnected,
  parentTerminal,
  parentState = "running",
  fallbackAttempt = 1,
  fallbackGeneration = 1
}) {
  const targetKey = typeof rawTarget?.target_key === "string" && rawTarget.target_key ? rawTarget.target_key : fallbackKey;
  const total = finiteNonNegative(rawTarget?.total ?? rawTarget?.bytes_total);
  const totalKind = normalizeTotalKind(rawTarget?.total_kind, total, Boolean(rawTarget?.estimated));
  const rawEtaKind = normalizeRawEtaKind(rawTarget?.eta_kind);
  const rawStatus = normalizeJobState(rawTarget?.status);
  const explicitlyNonTerminal = isTargetExplicitlyNonTerminal(rawStatus);
  const targetTerminal = parentTerminal || isTerminalState(rawStatus) || !explicitlyNonTerminal && (rawEtaKind === "done" || rawTarget?.phase === "done" || rawTarget?.phase === "failed" || rawTarget?.phase === "cancelled");
  let targetStatus;
  if (targetTerminal) {
    if (isTerminalState(rawStatus)) {
      targetStatus = rawStatus;
    } else if (rawTarget?.phase === "failed" || rawTarget?.failure_label) {
      targetStatus = "failed";
    } else if (rawTarget?.phase === "cancelled") {
      targetStatus = "cancelled";
    } else if (parentTerminal && isTerminalState(parentState)) {
      targetStatus = parentState;
    } else {
      targetStatus = "succeeded";
    }
  } else if (rawStatus !== "unobserved") {
    targetStatus = rawStatus;
  } else if (rawTarget?.phase === "queued" || rawTarget?.waiting_reason === "queued" || rawEtaKind === "queued") {
    targetStatus = "pending";
  } else if (rawTarget?.phase === "paused" || rawTarget?.waiting_reason === "paused" || rawEtaKind === "paused") {
    targetStatus = "paused";
  } else {
    targetStatus = parentState === "paused" ? "paused" : "running";
  }
  const targetDisconnected = !targetTerminal && (disconnected || rawEtaKind === "disconnected" || rawTarget?.waiting_reason === "disconnected");
  const effectiveStale = !targetTerminal && (parentStale || targetDisconnected || Boolean(rawTarget?.observation_stale));
  const waitingReason = normalizeWaitingReason(rawTarget?.waiting_reason, rawEtaKind, targetStatus, effectiveStale, targetDisconnected);
  const stopRate = isRateStopped({
    stale: effectiveStale,
    disconnected: targetDisconnected,
    terminal: targetTerminal,
    waitingReason,
    etaKind: rawEtaKind
  });
  const stopEta = isEtaStopped({
    stopRate,
    waitingReason,
    etaKind: rawEtaKind
  });
  const ratePerSec = stopRate ? null : finiteNonNegative(rawTarget?.rate_per_sec ?? rawTarget?.speed_bps);
  const etaSeconds = stopEta ? null : finiteNonNegative(rawTarget?.eta_seconds);
  const etaKind = normalizeEtaKind(rawEtaKind, {
    state: targetStatus,
    waitingReason,
    stale: effectiveStale,
    disconnected: targetDisconnected,
    totalKind,
    etaSeconds
  });
  const rawMeters = Array.isArray(rawTarget?.stage_meters) ? rawTarget.stage_meters : [];
  const rawWatermark = rawTarget?.watermark && typeof rawTarget.watermark === "object" ? rawTarget.watermark : {};
  const targetStageInstance = Number.isSafeInteger(rawTarget?.stage_instance) ? rawTarget.stage_instance : Number.isSafeInteger(rawWatermark.stage_instance) ? rawWatermark.stage_instance : 0;
  const watermarkStageInstance = Number.isSafeInteger(rawWatermark.stage_instance) && rawWatermark.stage_instance > 0 ? rawWatermark.stage_instance : targetStageInstance;
  const rawPhase = typeof rawTarget?.phase === "string" && rawTarget.phase ? rawTarget.phase : "";
  let phase;
  if (targetTerminal) {
    if (rawPhase === "done" || rawPhase === "failed" || rawPhase === "cancelled") {
      phase = rawPhase;
    } else {
      phase = targetStatus === "succeeded" ? "done" : targetStatus;
    }
  } else {
    phase = rawPhase || (targetStatus === "pending" ? "queued" : targetStatus === "paused" ? "paused" : "transfer");
  }
  const rawPercent = totalKind === "unknown" ? null : finiteNonNegative(rawTarget?.percent);
  const percent = totalKind === "unknown" ? null : rawPercent !== null ? rawPercent : targetStatus === "succeeded" ? 100 : null;
  return Object.freeze({
    target_key: targetKey,
    name: typeof rawTarget?.name === "string" && rawTarget.name ? rawTarget.name : targetKey,
    media_kind: typeof rawTarget?.media_kind === "string" && rawTarget.media_kind ? rawTarget.media_kind : "other",
    directory: Boolean(rawTarget?.directory),
    stage_instance: targetStageInstance,
    status: targetStatus,
    watermark: Object.freeze({
      attempt: Number.isSafeInteger(rawWatermark.attempt) && rawWatermark.attempt > 0 ? rawWatermark.attempt : fallbackAttempt,
      generation: Number.isSafeInteger(rawWatermark.generation) && rawWatermark.generation > 0 ? rawWatermark.generation : fallbackGeneration,
      sequence: Number.isSafeInteger(rawWatermark.sequence) ? rawWatermark.sequence : 0,
      stage_instance: watermarkStageInstance,
      observation_id: typeof rawWatermark.observation_id === "string" ? rawWatermark.observation_id : ""
    }),
    phase,
    unit: typeof rawTarget?.unit === "string" && rawTarget.unit ? rawTarget.unit : "bytes",
    completed: finiteNonNegative(rawTarget?.completed ?? rawTarget?.bytes_done) ?? 0,
    total,
    total_kind: totalKind,
    percent,
    rate_per_sec: ratePerSec,
    eta_seconds: etaSeconds,
    eta_kind: etaKind,
    eta_basis: typeof rawTarget?.eta_basis === "string" && rawTarget.eta_basis ? rawTarget.eta_basis : "target",
    waiting_reason: waitingReason,
    bytes_retried: finiteNonNegative(rawTarget?.bytes_retried) ?? 0,
    sealed: Boolean(rawTarget?.sealed),
    projected: Boolean(rawTarget?.projected),
    excluded: Boolean(rawTarget?.excluded),
    observation_stale: effectiveStale,
    failure_label: typeof rawTarget?.failure_label === "string" ? rawTarget.failure_label : null,
    stage_meters: Object.freeze(rawMeters.map((m) => projectStageMeter(m, {
      stale: effectiveStale,
      disconnected: targetDisconnected,
      terminal: targetTerminal,
      parentState: targetStatus
    })))
  });
}
function projectBridgeJobToJobRowState(rawJob, {
  disconnected = false,
  workspaceId = "default",
  previousRow = null,
  authoritativeReset = false,
  resetTargetPagination = false
} = {}) {
  const runCommandId = String(rawJob.run_command_id ?? rawJob.command_id ?? "");
  const nodeId = String(rawJob.node_id ?? "local");
  const rawProgress = rawJob.progress && typeof rawJob.progress === "object" ? rawJob.progress : {};
  const state = normalizeJobState(rawJob.state ?? rawProgress.state);
  const terminal = isTerminalState(state);
  const prevWm = !authoritativeReset ? previousRow?.progress?.watermark ?? null : null;
  const prevJobGuard = !authoritativeReset && previousRow ? getJobObservationGuard(previousRow) : emptyObservationGuard();
  const rawWm = rawProgress.watermark && typeof rawProgress.watermark === "object" ? rawProgress.watermark : {};
  const rawAttempt = firstSafeInteger(rawWm.attempt, rawProgress.attempt, rawJob.attempt);
  const hasExplicitAttempt = rawAttempt !== null && rawAttempt > 0;
  const rawGeneration = firstSafeInteger(rawWm.generation, rawProgress.generation, rawProgress.observation_generation, rawJob.generation, rawJob.observation_generation);
  const hasLiveGeneration = rawGeneration !== null && rawGeneration > 0;
  const rawSequence = firstSafeInteger(rawWm.sequence, rawProgress.sequence, rawJob.sequence);
  const hasLiveSequence = rawSequence !== null;
  const stageInstance = firstSafeInteger(rawWm.stage_instance, rawProgress.stage_instance, rawJob.stage_instance) ?? 0;
  const observationId = typeof rawWm.observation_id === "string" && rawWm.observation_id ? rawWm.observation_id : typeof rawProgress.observation_id === "string" ? rawProgress.observation_id : "";
  const hasLiveObservationId = observationId.length > 0;
  const effectiveAttempt = hasExplicitAttempt ? rawAttempt : prevWm?.attempt ?? 1;
  if (!authoritativeReset && !disconnected && previousRow && prevWm && isTerminalState(previousRow.progress.state) && !terminal && effectiveAttempt <= prevWm.attempt) {
    return previousRow;
  }
  if (!authoritativeReset && !disconnected && previousRow && hasLiveObservationId && prevJobGuard.retiredIds.has(observationId)) {
    return previousRow;
  }
  const prevState = previousRow?.progress?.state ?? null;
  const isDurableStateTransition = Boolean(previousRow && (!isTerminalState(prevState) && terminal || !isTerminalState(prevState) && state === "paused" || prevState === "paused" && (state === "running" || state === "pending" || state === "draining")));
  const isDurableNewerAttempt = Boolean(previousRow && prevWm && hasExplicitAttempt && rawAttempt > prevWm.attempt && !hasLiveSequence && !hasLiveGeneration);
  const durableLifecycleTransition = Boolean(previousRow && prevWm && (isDurableStateTransition || isDurableNewerAttempt) && effectiveAttempt >= prevWm.attempt && (!hasLiveGeneration || rawGeneration >= prevWm.generation) && (!hasLiveGeneration && !hasLiveSequence || !hasLiveSequence && hasLiveGeneration && rawGeneration >= prevWm.generation || !hasLiveGeneration && !hasLiveObservationId && (terminal || state === "paused")));
  const boundForObs = hasLiveObservationId ? prevJobGuard.idBindings.get(observationId) ?? null : null;
  const effectiveGeneration = hasLiveGeneration ? rawGeneration : (durableLifecycleTransition || disconnected) && prevWm ? prevWm.generation : boundForObs ? boundForObs.generation : 1;
  const effectiveSequence = hasLiveSequence ? rawSequence : (durableLifecycleTransition || disconnected) && prevWm ? prevWm.sequence : 0;
  const incomingWatermark = {
    attempt: effectiveAttempt,
    generation: effectiveGeneration,
    sequence: effectiveSequence,
    stage_instance: stageInstance || ((durableLifecycleTransition || disconnected) && prevWm ? prevWm.stage_instance : 0),
    observation_id: observationId || ((durableLifecycleTransition || disconnected) && prevWm ? prevWm.observation_id : "")
  };
  let nextJobGuard = prevJobGuard;
  let watermark;
  if (authoritativeReset || !previousRow) {
    const hasAnyLive = hasLiveSequence || hasLiveGeneration || hasLiveObservationId;
    if (hasAnyLive) {
      const evaluated = evaluateObservationWatermark(emptyObservationGuard(), incomingWatermark);
      nextJobGuard = evaluated.guard;
    } else {
      nextJobGuard = emptyObservationGuard();
    }
    watermark = Object.freeze(incomingWatermark);
  } else if (disconnected) {
    const mergedWm = {
      attempt: prevWm ? Math.max(incomingWatermark.attempt, prevWm.attempt) : incomingWatermark.attempt,
      generation: prevWm ? Math.max(incomingWatermark.generation, prevWm.generation) : incomingWatermark.generation,
      sequence: prevWm && incomingWatermark.generation <= prevWm.generation ? Math.max(incomingWatermark.sequence, prevWm.sequence) : incomingWatermark.sequence,
      stage_instance: incomingWatermark.stage_instance || (prevWm?.stage_instance ?? 0),
      observation_id: incomingWatermark.observation_id || (prevWm?.observation_id ?? "")
    };
    nextJobGuard = cloneObservationGuard(prevJobGuard);
    watermark = Object.freeze(mergedWm);
  } else if (durableLifecycleTransition) {
    nextJobGuard = cloneObservationGuard(prevJobGuard);
    if (prevWm && effectiveAttempt > prevWm.attempt) {
      if (nextJobGuard.active?.observation_id) {
        retireObservationId(nextJobGuard, nextJobGuard.active.observation_id);
      }
      nextJobGuard.active = null;
      watermark = Object.freeze({
        attempt: effectiveAttempt,
        generation: effectiveGeneration,
        sequence: hasLiveSequence ? rawSequence : 0,
        stage_instance: stageInstance,
        observation_id: observationId
      });
      if (hasLiveObservationId) {
        bindObservationId(nextJobGuard, observationId, watermark.generation, watermark.attempt);
        nextJobGuard.active = { ...watermark };
      }
    } else {
      watermark = Object.freeze({
        attempt: effectiveAttempt,
        generation: effectiveGeneration,
        sequence: prevWm ? Math.max(rawSequence ?? 0, prevWm.sequence) : rawSequence ?? 0,
        stage_instance: stageInstance || (prevWm?.stage_instance ?? 0),
        observation_id: observationId || (prevWm?.observation_id ?? "")
      });
      if (nextJobGuard.active || watermark.sequence > 0 || watermark.observation_id || watermark.generation > 1) {
        nextJobGuard.active = { ...watermark };
      }
    }
  } else {
    const evaluated = evaluateObservationWatermark(prevJobGuard, incomingWatermark);
    if (!evaluated.accepted) {
      return previousRow;
    }
    nextJobGuard = evaluated.guard;
    watermark = Object.freeze(incomingWatermark);
  }
  const rawEtaKind = normalizeRawEtaKind(rawProgress.eta_kind ?? rawJob.eta_kind);
  const rawWaitingReason = rawProgress.waiting_reason ?? rawJob.waiting_reason;
  const wireDisconnected = !terminal && (disconnected || rawEtaKind === "disconnected" || rawWaitingReason === "disconnected");
  const observationStale = !terminal && (wireDisconnected || Boolean(rawJob.observation_stale) || Boolean(rawProgress.observation_stale));
  const waitingReason = normalizeWaitingReason(rawWaitingReason, rawEtaKind, state, observationStale, wireDisconnected);
  const stopRate = isRateStopped({
    stale: observationStale,
    disconnected: wireDisconnected,
    terminal,
    waitingReason,
    etaKind: rawEtaKind
  });
  const stopEta = isEtaStopped({
    stopRate,
    waitingReason,
    etaKind: rawEtaKind
  });
  const completed = finiteNonNegative(rawProgress.completed ?? rawJob.bytes_done) ?? 0;
  const total = finiteNonNegative(rawProgress.total ?? rawJob.bytes_total);
  const totalKind = normalizeTotalKind(rawProgress.total_kind ?? rawJob.total_kind, total, Boolean(rawProgress.estimated));
  const rawDisplayPercent = totalKind === "unknown" && state !== "succeeded" ? null : finiteNonNegative(rawProgress.display_percent ?? rawJob.display_percent ?? rawJob.percent ?? rawProgress.exact_percent ?? rawJob.exact_percent);
  const rawExactPercent = totalKind === "unknown" && state !== "succeeded" ? null : finiteNonNegative(rawProgress.exact_percent ?? rawJob.exact_percent ?? rawJob.percent);
  const clampedDisplayPercent = rawDisplayPercent === null ? null : state === "succeeded" ? Math.min(100, Math.floor(rawDisplayPercent)) : Math.min(99, Math.floor(rawDisplayPercent));
  const ratePerSec = stopRate ? null : finiteNonNegative(rawProgress.rate_per_sec ?? rawJob.rate_per_sec ?? rawJob.speed_bps);
  const etaSeconds = stopEta ? null : finiteNonNegative(rawProgress.eta_seconds ?? rawJob.eta_seconds);
  const etaKind = normalizeEtaKind(rawEtaKind, {
    state,
    waitingReason,
    stale: observationStale,
    disconnected: wireDisconnected,
    totalKind,
    etaSeconds
  });
  let stageMeters;
  if (Array.isArray(rawProgress.stage_meters) && rawProgress.stage_meters.length > 0) {
    stageMeters = rawProgress.stage_meters.map((m) => projectStageMeter(m, {
      stale: observationStale,
      disconnected: wireDisconnected,
      terminal,
      parentState: state
    }));
  } else {
    stageMeters = [];
    if (finiteNonNegative(rawProgress.source_bytes) !== null) {
      const sourceTotal = finiteNonNegative(rawProgress.source_total);
      stageMeters.push(projectStageMeter({
        phase: "source_download",
        unit: "bytes",
        stage_instance: stageInstance,
        completed: rawProgress.source_bytes,
        total: sourceTotal,
        total_kind: normalizeTotalKind(null, sourceTotal, Boolean(rawProgress.source_estimated)),
        rate_per_sec: ratePerSec,
        eta_seconds: null,
        eta_kind: etaKind,
        eta_basis: "source_download",
        waiting_reason: waitingReason,
        bytes_retried: finiteNonNegative(rawProgress.source_bytes_retried) ?? 0
      }, { stale: observationStale, disconnected: wireDisconnected, terminal, parentState: state }));
    }
    if (rawJob.phase && rawJob.phase !== "source_download") {
      stageMeters.push(projectStageMeter({
        phase: rawJob.phase,
        unit: typeof rawJob.unit === "string" ? rawJob.unit : "bytes",
        stage_instance: stageInstance,
        completed,
        total,
        total_kind: totalKind,
        percent: rawExactPercent,
        rate_per_sec: finiteNonNegative(rawProgress.source_bytes) !== null ? null : ratePerSec,
        eta_seconds: etaSeconds,
        eta_kind: etaKind,
        eta_basis: typeof rawProgress.eta_basis === "string" && rawProgress.eta_basis ? rawProgress.eta_basis : "overall",
        waiting_reason: waitingReason,
        bytes_retried: finiteNonNegative(rawProgress.bytes_retried ?? rawJob.bytes_retried) ?? 0
      }, { stale: observationStale, disconnected: wireDisconnected, terminal, parentState: state }));
    }
  }
  const incomingTargets = new Map;
  const rawTargets = rawJob.targets;
  const prevTargets = previousRow?.targets && typeof previousRow.targets === "object" ? previousRow.targets : null;
  const sameAttemptAsPrevious = Boolean(previousRow && !authoritativeReset && watermark.attempt === previousRow.progress.watermark.attempt);
  const registerIncomingTarget = (rawTarget, fallbackKey) => {
    if (!rawTarget || typeof rawTarget !== "object")
      return;
    const targetKey = typeof rawTarget.target_key === "string" && rawTarget.target_key ? rawTarget.target_key : fallbackKey;
    const prevTarget = sameAttemptAsPrevious ? prevTargets?.[targetKey] ?? null : null;
    const prevTargetGuard = prevTarget ? getTargetObservationGuard(prevTarget) : emptyObservationGuard();
    const rawTargetWm = rawTarget.watermark && typeof rawTarget.watermark === "object" ? rawTarget.watermark : null;
    const rawTargetAttempt = firstSafeInteger(rawTargetWm?.attempt);
    const hasTargetAttempt = rawTargetAttempt !== null && rawTargetAttempt > 0;
    const rawTargetGeneration = firstSafeInteger(rawTargetWm?.generation);
    const hasTargetGeneration = rawTargetGeneration !== null && rawTargetGeneration > 0;
    const rawTargetSequence = firstSafeInteger(rawTargetWm?.sequence);
    const hasTargetSequence = rawTargetSequence !== null;
    const targetObsId = typeof rawTargetWm?.observation_id === "string" ? rawTargetWm.observation_id : "";
    const hasTargetObsId = targetObsId.length > 0;
    const hasTargetLiveWatermark = Boolean(hasTargetGeneration || hasTargetSequence || hasTargetObsId);
    const boundTargetObs = hasTargetObsId ? prevTargetGuard.idBindings.get(targetObsId) ?? null : null;
    let projected = projectTargetRow(rawTarget, fallbackKey, {
      parentStale: observationStale,
      disconnected: wireDisconnected,
      parentTerminal: terminal,
      parentState: state,
      fallbackAttempt: prevTarget?.watermark?.attempt ?? watermark.attempt,
      fallbackGeneration: boundTargetObs ? boundTargetObs.generation : 1
    });
    if (prevTarget) {
      const nextName = projected.name === projected.target_key && prevTarget.name !== prevTarget.target_key ? prevTarget.name : projected.name;
      const nextMediaKind = projected.media_kind === "other" && prevTarget.media_kind !== "other" ? prevTarget.media_kind : projected.media_kind;
      if (nextName !== projected.name || nextMediaKind !== projected.media_kind) {
        projected = Object.freeze({
          ...projected,
          name: nextName,
          media_kind: nextMediaKind
        });
      }
    }
    if (prevTarget && !disconnected) {
      if (isTargetTerminal(prevTarget) && !isTargetTerminal(projected)) {
        incomingTargets.set(projected.target_key, prevTarget);
        return;
      }
      if (hasTargetObsId && prevTargetGuard.retiredIds.has(targetObsId)) {
        incomingTargets.set(projected.target_key, prevTarget);
        return;
      }
      const targetDurableTransition = Boolean(!isTargetTerminal(prevTarget) && isTargetTerminal(projected) || prevTarget.status !== "paused" && projected.status === "paused" || prevTarget.status === "paused" && isTargetExplicitlyNonTerminal(projected.status) && projected.status !== "paused");
      const allowTargetDurableWithoutLiveGen = Boolean(targetDurableTransition && (!hasTargetGeneration || rawTargetGeneration >= prevTarget.watermark.generation) && (!hasTargetLiveWatermark || !hasTargetGeneration && !hasTargetObsId));
      if (allowTargetDurableWithoutLiveGen) {
        const preservedWm = Object.freeze({
          attempt: hasTargetAttempt ? rawTargetAttempt : prevTarget.watermark.attempt,
          generation: hasTargetGeneration ? rawTargetGeneration : prevTarget.watermark.generation,
          sequence: Math.max(rawTargetSequence ?? 0, prevTarget.watermark.sequence),
          stage_instance: projected.watermark.stage_instance || prevTarget.watermark.stage_instance,
          observation_id: targetObsId || prevTarget.watermark.observation_id
        });
        projected = Object.freeze({ ...projected, watermark: preservedWm });
        const nextTargetGuard = cloneObservationGuard(prevTargetGuard);
        if (nextTargetGuard.active || preservedWm.sequence > 0 || preservedWm.observation_id || preservedWm.generation > 1) {
          nextTargetGuard.active = { ...preservedWm };
        }
        TARGET_OBSERVATION_GUARDS.set(projected, nextTargetGuard);
        incomingTargets.set(projected.target_key, projected);
        return;
      }
      if (hasTargetLiveWatermark) {
        const evaluated = evaluateObservationWatermark(prevTargetGuard, projected.watermark);
        if (!evaluated.accepted) {
          incomingTargets.set(projected.target_key, prevTarget);
          return;
        }
        TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
        incomingTargets.set(projected.target_key, projected);
        return;
      }
      if (prevTargetGuard.active) {
        projected = Object.freeze({ ...projected, watermark: prevTarget.watermark });
        TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
      } else {
        copyTargetObservationGuard(prevTarget, projected);
      }
      incomingTargets.set(projected.target_key, projected);
      return;
    }
    if (disconnected && prevTarget) {
      if (!hasTargetLiveWatermark && prevTarget.watermark) {
        projected = Object.freeze({ ...projected, watermark: prevTarget.watermark });
      }
      TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
    } else if (hasTargetLiveWatermark) {
      const evaluated = evaluateObservationWatermark(emptyObservationGuard(), projected.watermark);
      TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
    }
    incomingTargets.set(projected.target_key, projected);
  };
  if (Array.isArray(rawTargets)) {
    for (let i = 0;i < rawTargets.length; i += 1) {
      registerIncomingTarget(rawTargets[i], `target-${i}`);
    }
  } else if (rawTargets && typeof rawTargets === "object") {
    for (const [key, target] of Object.entries(rawTargets)) {
      registerIncomingTarget(target, key);
    }
  }
  const hasIncomingTargets = incomingTargets.size > 0;
  const targetsDone = Number.isSafeInteger(rawProgress.targets_done) ? rawProgress.targets_done : Number.isSafeInteger(rawJob.items_done) ? rawJob.items_done : 0;
  const targetsFinal = Boolean(rawProgress.targets_final !== undefined ? rawProgress.targets_final : terminal);
  const prevTargetsDone = previousRow?.progress?.targets_done ?? 0;
  const shouldResetPagination = Boolean(authoritativeReset || resetTargetPagination);
  const targetsMap = {};
  if (!shouldResetPagination && sameAttemptAsPrevious && prevTargets && Object.keys(prevTargets).length > 0) {
    for (const [key, prevTarget] of Object.entries(prevTargets)) {
      if (incomingTargets.has(key)) {
        targetsMap[key] = incomingTargets.get(key);
        continue;
      }
      if (isTargetTerminal(prevTarget)) {
        targetsMap[key] = prevTarget;
      } else if (terminal) {
        targetsMap[key] = reconcileTargetToTerminal(prevTarget, state);
      } else if (state === "paused") {
        targetsMap[key] = reconcileTargetToPaused(prevTarget, observationStale);
      } else if (observationStale) {
        targetsMap[key] = markTargetStale(prevTarget, waitingReason);
      } else if (hasIncomingTargets) {
        if (isTargetQueued(prevTarget)) {
          targetsMap[key] = prevTarget.status === "paused" ? copyTargetObservationGuard(prevTarget, Object.freeze({
            ...prevTarget,
            status: "pending",
            phase: "queued",
            rate_per_sec: null,
            eta_seconds: null,
            eta_kind: "queued",
            waiting_reason: "queued",
            observation_stale: false
          })) : prevTarget;
        } else {
          targetsMap[key] = reconcileDepartedActiveTarget(prevTarget);
        }
      } else if (targetsDone > prevTargetsDone && isTargetActive(prevTarget)) {
        targetsMap[key] = reconcileDepartedActiveTarget(prevTarget);
      } else if (waitingReason === "stalled" && isTargetActive(prevTarget)) {
        targetsMap[key] = reconcileTargetToStalled(prevTarget, ratePerSec === 0 ? 0 : null);
      } else {
        targetsMap[key] = prevTarget;
      }
    }
    for (const [key, target] of incomingTargets.entries()) {
      if (!Object.hasOwn(targetsMap, key)) {
        targetsMap[key] = target;
      }
    }
  } else {
    for (const [key, target] of incomingTargets.entries()) {
      targetsMap[key] = target;
    }
  }
  const loadedTargetCount = Object.keys(targetsMap).length;
  const effectiveTargetsKnown = Number.isSafeInteger(rawProgress.targets_known) ? rawProgress.targets_known : Number.isSafeInteger(rawJob.targets_total) ? rawJob.targets_total : Number.isSafeInteger(rawJob.items_total) ? rawJob.items_total : loadedTargetCount;
  const prevPagination = !shouldResetPagination && sameAttemptAsPrevious && previousRow ? JOB_PAGINATION_STATES.get(previousRow) ?? null : null;
  const rawNextCursor = typeof rawJob.next_target_cursor === "string" && rawJob.next_target_cursor ? rawJob.next_target_cursor : null;
  const rawHasMore = Boolean(rawJob.has_more_targets);
  let nextTargetCursor = rawNextCursor;
  let hasMoreTargets = rawHasMore;
  let nextPagination = null;
  if (prevPagination && prevPagination.paginated) {
    const targetsGrew = prevPagination.targetsKnown !== null && effectiveTargetsKnown > prevPagination.targetsKnown;
    const moreExistThanLoaded = prevPagination.exhausted && effectiveTargetsKnown > loadedTargetCount;
    if (targetsGrew || moreExistThanLoaded) {
      hasMoreTargets = true;
      nextTargetCursor = null;
      nextPagination = Object.freeze({
        paginated: true,
        exhausted: false,
        cursor: null,
        targetsKnown: effectiveTargetsKnown,
        attempt: watermark.attempt
      });
    } else if (prevPagination.exhausted) {
      hasMoreTargets = false;
      nextTargetCursor = null;
      nextPagination = prevPagination;
    } else {
      hasMoreTargets = true;
      nextTargetCursor = prevPagination.cursor;
      nextPagination = prevPagination;
    }
  }
  const resolveCapability = (canFlag, supportsFlag) => {
    const hasCan = typeof canFlag === "boolean";
    const hasSupports = typeof supportsFlag === "boolean";
    if (hasCan && hasSupports)
      return canFlag && supportsFlag;
    if (hasCan)
      return canFlag;
    if (hasSupports)
      return supportsFlag;
    return false;
  };
  const replacedByCommandId = typeof rawJob.replaced_by_command_id === "string" && rawJob.replaced_by_command_id ? rawJob.replaced_by_command_id : null;
  const replacesCommandId = typeof rawJob.replaces_command_id === "string" && rawJob.replaces_command_id ? rawJob.replaces_command_id : null;
  const supportsPause = !terminal && (state === "pending" || state === "running" || state === "draining") && resolveCapability(rawJob.can_pause, rawJob.supports_pause);
  const supportsResume = !terminal && state === "paused" && resolveCapability(rawJob.can_resume, rawJob.supports_resume);
  const supportsCancel = !terminal && resolveCapability(rawJob.can_cancel, rawJob.supports_cancel);
  const supportsRetry = !replacedByCommandId && resolveCapability(rawJob.can_retry, rawJob.supports_retry);
  const phase = typeof rawProgress.phase === "string" && rawProgress.phase ? rawProgress.phase : typeof rawJob.phase === "string" && rawJob.phase ? rawJob.phase : state;
  const rawOrigin = typeof rawJob.origin === "string" ? rawJob.origin : null;
  const origin = rawOrigin === "capture" || rawOrigin === "subscription" || rawOrigin === "source" ? rawOrigin : previousRow && typeof previousRow.origin === "string" ? previousRow.origin : null;
  const resultRow = Object.freeze({
    run_command_id: runCommandId,
    namespace: typeof rawJob.namespace === "string" && rawJob.namespace ? rawJob.namespace : "import",
    workspace_id: typeof rawJob.workspace_id === "string" && rawJob.workspace_id ? rawJob.workspace_id : workspaceId,
    node_id: nodeId,
    name: typeof rawJob.name === "string" && rawJob.name ? rawJob.name : typeof rawJob.title === "string" && rawJob.title ? rawJob.title : runCommandId,
    provider_id: typeof rawJob.provider_id === "string" && rawJob.provider_id ? rawJob.provider_id : typeof rawJob.provider === "string" && rawJob.provider ? rawJob.provider : "trove.browser",
    ...origin ? { origin } : {},
    durable_revision: Number.isSafeInteger(rawJob.durable_revision) ? rawJob.durable_revision : null,
    progress: Object.freeze({
      watermark,
      stage_instance: stageInstance,
      observation_status: terminal ? "completed" : observationStale ? "inactive_unobserved" : "live",
      state,
      phase,
      completed,
      total,
      total_kind: totalKind,
      exact_percent: rawExactPercent,
      display_percent: clampedDisplayPercent,
      bytes_retried: finiteNonNegative(rawProgress.bytes_retried ?? rawJob.bytes_retried) ?? 0,
      rate_per_sec: ratePerSec,
      eta_seconds: etaSeconds,
      eta_kind: etaKind,
      eta_basis: typeof rawProgress.eta_basis === "string" && rawProgress.eta_basis ? rawProgress.eta_basis : "overall",
      waiting_reason: waitingReason,
      observation_stale: observationStale,
      targets_known: effectiveTargetsKnown,
      targets_done: targetsDone,
      targets_final: targetsFinal,
      last_sample_at_ms: finiteNonNegative(rawProgress.last_sample_at_ms ?? rawJob.updated_at_ms) ?? 0,
      stage_meters: Object.freeze(stageMeters)
    }),
    expanded: previousRow ? Boolean(previousRow.expanded) : Boolean(rawJob.expanded),
    targets: freezeSortedTargetsMap(targetsMap),
    next_target_cursor: nextTargetCursor,
    has_more_targets: hasMoreTargets,
    supports_pause: supportsPause,
    supports_resume: supportsResume,
    supports_cancel: supportsCancel,
    supports_retry: supportsRetry,
    can_pause: supportsPause,
    can_resume: supportsResume,
    can_cancel: supportsCancel,
    can_retry: supportsRetry,
    replaced_by_command_id: replacedByCommandId,
    replaces_command_id: replacesCommandId,
    local_date_type_path: typeof rawJob.local_date_type_path === "string" ? rawJob.local_date_type_path : null,
    error_code: typeof rawJob.error_code === "string" ? rawJob.error_code : null,
    error_id: typeof rawProgress.error_id === "string" ? rawProgress.error_id : typeof rawJob.error_id === "string" ? rawJob.error_id : null
  });
  JOB_OBSERVATION_GUARDS.set(resultRow, nextJobGuard);
  if (nextPagination) {
    JOB_PAGINATION_STATES.set(resultRow, nextPagination);
  }
  return resultRow;
}
function mergeJobTargetsPage(currentJob, pageTargets, { hasMoreTargets = false, nextTargetCursor = null } = {}) {
  const parentTerminal = isTerminalState(currentJob.progress.state);
  const parentStale = Boolean(currentJob.progress.observation_stale);
  const parentState = currentJob.progress.state;
  const fallbackAttempt = currentJob.progress.watermark?.attempt ?? 1;
  const fallbackGeneration = currentJob.progress.watermark?.generation ?? 1;
  const nextTargets = { ...currentJob.targets ?? {} };
  const projectedPage = [];
  for (const rawTarget of Array.isArray(pageTargets) ? pageTargets : []) {
    if (!rawTarget || typeof rawTarget !== "object")
      continue;
    const targetKey = typeof rawTarget.target_key === "string" ? rawTarget.target_key : "";
    if (!targetKey)
      continue;
    const existing = nextTargets[targetKey] ?? null;
    const prevTargetGuard = existing ? getTargetObservationGuard(existing) : emptyObservationGuard();
    const rawTargetWm = rawTarget.watermark && typeof rawTarget.watermark === "object" ? rawTarget.watermark : null;
    const rawTargetGeneration = firstSafeInteger(rawTargetWm?.generation);
    const hasTargetGeneration = rawTargetGeneration !== null && rawTargetGeneration > 0;
    const rawTargetSequence = firstSafeInteger(rawTargetWm?.sequence);
    const hasTargetSequence = rawTargetSequence !== null;
    const targetObsId = typeof rawTargetWm?.observation_id === "string" ? rawTargetWm.observation_id : "";
    const hasTargetObsId = targetObsId.length > 0;
    const hasTargetLiveWatermark = Boolean(hasTargetGeneration || hasTargetSequence || hasTargetObsId);
    const boundTargetObs = hasTargetObsId ? prevTargetGuard.idBindings.get(targetObsId) ?? null : null;
    let projected = projectTargetRow(rawTarget, targetKey, {
      parentStale,
      disconnected: false,
      parentTerminal,
      parentState,
      fallbackAttempt: existing?.watermark?.attempt ?? fallbackAttempt,
      fallbackGeneration: boundTargetObs ? boundTargetObs.generation : fallbackGeneration
    });
    if (!existing) {
      if (hasTargetLiveWatermark) {
        const evaluated = evaluateObservationWatermark(emptyObservationGuard(), projected.watermark);
        TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
      }
      nextTargets[targetKey] = projected;
      projectedPage.push(projected);
      continue;
    }
    const preserveLiveWithDurableMeta = () => {
      const nextName = existing.name === existing.target_key && projected.name !== projected.target_key ? projected.name : existing.name;
      const nextMediaKind = existing.media_kind === "other" && projected.media_kind !== "other" ? projected.media_kind : existing.media_kind;
      const nextDirectory = Boolean(existing.directory || projected.directory);
      if (nextName === existing.name && nextMediaKind === existing.media_kind && nextDirectory === existing.directory) {
        return existing;
      }
      const patched = Object.freeze({
        ...existing,
        name: nextName,
        media_kind: nextMediaKind,
        directory: nextDirectory
      });
      return copyTargetObservationGuard(existing, patched);
    };
    if (isTargetTerminal(existing) && !isTargetTerminal(projected)) {
      const kept = preserveLiveWithDurableMeta();
      nextTargets[targetKey] = kept;
      projectedPage.push(kept);
      continue;
    }
    if (isTargetTerminal(projected)) {
      if (hasTargetObsId && prevTargetGuard.retiredIds.has(targetObsId)) {
        const kept = preserveLiveWithDurableMeta();
        nextTargets[targetKey] = kept;
        projectedPage.push(kept);
        continue;
      }
      if (!hasTargetLiveWatermark && existing.watermark) {
        projected = Object.freeze({ ...projected, watermark: existing.watermark });
      }
      TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
      nextTargets[targetKey] = projected;
      projectedPage.push(projected);
      continue;
    }
    if (hasTargetLiveWatermark) {
      if (hasTargetObsId && prevTargetGuard.retiredIds.has(targetObsId)) {
        const kept = preserveLiveWithDurableMeta();
        nextTargets[targetKey] = kept;
        projectedPage.push(kept);
        continue;
      }
      const evaluated = evaluateObservationWatermark(prevTargetGuard, projected.watermark);
      if (!evaluated.accepted) {
        const kept = preserveLiveWithDurableMeta();
        nextTargets[targetKey] = kept;
        projectedPage.push(kept);
        continue;
      }
      if (projected.name === projected.target_key && existing.name !== existing.target_key) {
        projected = Object.freeze({ ...projected, name: existing.name });
      }
      TARGET_OBSERVATION_GUARDS.set(projected, evaluated.guard);
      nextTargets[targetKey] = projected;
      projectedPage.push(projected);
      continue;
    }
    const existingHasLiveActive = isTargetActive(existing) && !existing.observation_stale && (existing.rate_per_sec !== null || Array.isArray(existing.stage_meters) && existing.stage_meters.some((m) => m.rate_per_sec !== null) || prevTargetGuard.active !== null);
    if (existingHasLiveActive) {
      const kept = preserveLiveWithDurableMeta();
      nextTargets[targetKey] = kept;
      projectedPage.push(kept);
      continue;
    }
    if (prevTargetGuard.active) {
      projected = Object.freeze({ ...projected, watermark: existing.watermark });
      TARGET_OBSERVATION_GUARDS.set(projected, cloneObservationGuard(prevTargetGuard));
    } else {
      copyTargetObservationGuard(existing, projected);
    }
    nextTargets[targetKey] = projected;
    projectedPage.push(projected);
  }
  const sortedTargets = freezeSortedTargetsMap(nextTargets);
  const effectiveHasMore = Boolean(hasMoreTargets);
  const effectiveCursor = effectiveHasMore && typeof nextTargetCursor === "string" && nextTargetCursor ? nextTargetCursor : null;
  const mergedCount = Object.keys(sortedTargets).length;
  const knownAtPage = Number.isSafeInteger(currentJob.progress.targets_known) ? Math.max(currentJob.progress.targets_known, mergedCount) : mergedCount;
  const updatedJob = Object.freeze({
    ...currentJob,
    targets: sortedTargets,
    has_more_targets: effectiveHasMore,
    next_target_cursor: effectiveCursor
  });
  copyJobObservationGuard(currentJob, updatedJob);
  JOB_PAGINATION_STATES.set(updatedJob, Object.freeze({
    paginated: true,
    exhausted: !effectiveHasMore,
    cursor: effectiveCursor,
    targetsKnown: knownAtPage,
    attempt: fallbackAttempt
  }));
  return { updatedJob, projectedPage };
}
function projectBatchSummaryToViewThisBatch(rawBatch, fallbackRunCommandId = "") {
  if (!rawBatch || typeof rawBatch !== "object")
    return null;
  const importedFileIds = [...new Set(Array.isArray(rawBatch.imported_file_ids) ? rawBatch.imported_file_ids.filter((id) => typeof id === "string" && id.length > 0) : [])];
  const importedWorkIds = [...new Set(Array.isArray(rawBatch.imported_work_ids) ? rawBatch.imported_work_ids.filter((id) => typeof id === "string" && id.length > 0) : [])];
  const missingMappingTargets = Array.isArray(rawBatch.missing_mapping_targets) ? rawBatch.missing_mapping_targets.filter((id) => typeof id === "string") : [];
  const unownedFileIds = Array.isArray(rawBatch.unowned_file_ids) ? rawBatch.unowned_file_ids.filter((id) => typeof id === "string") : [];
  const syncLagFileIds = Array.isArray(rawBatch.sync_lag_file_ids) ? rawBatch.sync_lag_file_ids.filter((id) => typeof id === "string") : [];
  const coverage = typeof rawBatch.coverage === "string" ? rawBatch.coverage : "complete";
  const addedProjected = finiteNonNegative(rawBatch.added_projected_files) ?? 0;
  const updatedProjected = finiteNonNegative(rawBatch.updated_projected_files) ?? 0;
  const importedFileTotal = finiteNonNegative(rawBatch.imported_file_total) ?? importedFileIds.length;
  const importedWorkTotal = finiteNonNegative(rawBatch.imported_work_total) ?? importedWorkIds.length;
  let status = typeof rawBatch.status === "string" ? rawBatch.status : null;
  if (!status) {
    if (coverage === "expired" || coverage === "evicted")
      status = "results_expired";
    else if (syncLagFileIds.length > 0)
      status = "sync_lag";
    else if (missingMappingTargets.length > 0)
      status = "missing_mapping";
    else if (unownedFileIds.length > 0 && importedWorkIds.length === 0)
      status = "unowned";
    else if (importedFileTotal === 0 && importedWorkTotal === 0)
      status = "empty";
    else
      status = "ready";
  }
  return Object.freeze({
    run_command_id: String(rawBatch.run_command_id ?? fallbackRunCommandId),
    coverage,
    status,
    processed_count: finiteNonNegative(rawBatch.processed_count) ?? 0,
    added_projected_files: addedProjected,
    updated_projected_files: updatedProjected,
    unchanged_count: finiteNonNegative(rawBatch.unchanged_count) ?? 0,
    confirmed_skip_count: finiteNonNegative(rawBatch.confirmed_skip_count) ?? 0,
    skipped_count: finiteNonNegative(rawBatch.skipped_count) ?? 0,
    failed_count: finiteNonNegative(rawBatch.failed_count) ?? 0,
    quarantined_count: finiteNonNegative(rawBatch.quarantined_count) ?? 0,
    directory_count: finiteNonNegative(rawBatch.directory_count) ?? 0,
    total_targets: finiteNonNegative(rawBatch.total_targets) ?? 0,
    imported_file_total: importedFileTotal,
    imported_work_total: importedWorkTotal,
    has_authoritative_summary: Boolean(rawBatch.has_authoritative_summary ?? true),
    imported_file_ids: Object.freeze(importedFileIds),
    imported_work_ids: Object.freeze(importedWorkIds),
    missing_mapping_targets: Object.freeze(missingMappingTargets),
    unowned_file_ids: Object.freeze(unownedFileIds),
    sync_lag_file_ids: Object.freeze(syncLagFileIds),
    next_cursor: typeof rawBatch.next_cursor === "string" ? rawBatch.next_cursor : null,
    has_more: Boolean(rawBatch.has_more)
  });
}
function resolvePrimaryNode(bridgeState) {
  const nodes = Array.isArray(bridgeState?.nodes) ? bridgeState.nodes : [];
  const preferred = bridgeState?.preferences?.capture_target_node_id;
  return nodes.find((n) => n.node_id === preferred) ?? nodes.find((n) => n.online) ?? nodes[0] ?? null;
}
function projectBridgeStateToConnectionSnapshot(payload, previous = null) {
  const state = payload?.state && typeof payload.state === "object" ? payload.state : {};
  const primaryNode = resolvePrimaryNode(state);
  const rawConn = state.connection && typeof state.connection === "object" ? state.connection : null;
  const connected = Boolean(payload?.connected) && state.host_connected !== false;
  const connecting = Boolean(payload?.connecting) && !connected;
  let phase;
  if (typeof rawConn?.phase === "string" && connected) {
    phase = rawConn.phase;
  } else if (typeof rawConn?.phase === "string" && ["unauthorized", "daemon_unavailable", "offline", "reconnecting"].includes(rawConn.phase)) {
    phase = rawConn.phase;
  } else if (connected) {
    phase = "connected";
  } else if (connecting) {
    phase = "reconnecting";
  } else if (payload?.reason === "daemon_unavailable") {
    phase = "daemon_unavailable";
  } else if (payload?.reason === "unauthorized") {
    phase = "unauthorized";
  } else {
    phase = "offline";
  }
  const nodes = Array.isArray(state.nodes) ? state.nodes : [];
  const hasRemoteOnline = nodes.some((n) => n.kind === "remote" && n.online);
  const hasLocalOnline = nodes.some((n) => n.kind === "local" && n.online);
  const rawCaps = rawConn?.capabilities && typeof rawConn.capabilities === "object" ? rawConn.capabilities : null;
  const nativeRpcCaps = resolveNativeRpcCapabilities(state, payload?.native_capabilities ?? payload?.capabilities ?? null);
  const readOnly = Boolean(rawConn?.read_only || state.library?.read_only);
  const capabilities = Object.freeze({
    local_library: rawCaps?.local_library !== undefined ? Boolean(rawCaps.local_library) && connected && phase === "connected" && !readOnly : connected && phase === "connected" && !readOnly && (hasLocalOnline || nodes.length > 0),
    local_management: rawCaps?.local_management !== undefined ? Boolean(rawCaps.local_management) && connected && phase === "connected" : connected && phase === "connected" && (hasLocalOnline || nodes.length > 0),
    remote_media: rawCaps?.remote_media !== undefined ? Boolean(rawCaps.remote_media) && connected && phase === "connected" : connected && phase === "connected" && hasRemoteOnline,
    remote_management: rawCaps?.remote_management !== undefined ? Boolean(rawCaps.remote_management) && connected && phase === "connected" : connected && phase === "connected" && hasRemoteOnline,
    search_ready: rawCaps?.search_ready !== undefined ? Boolean(rawCaps.search_ready) && nativeRpcCaps.library_panel && connected && phase === "connected" : nativeRpcCaps.library_panel && connected && phase === "connected",
    library_panel: nativeRpcCaps.library_panel && connected && phase === "connected",
    command_receipts: nativeRpcCaps.command_receipts && connected && phase === "connected",
    job_results: nativeRpcCaps.job_results && connected && phase === "connected"
  });
  const routeGeneration = Number.isSafeInteger(payload?.route_generation) ? payload.route_generation : Number.isSafeInteger(rawConn?.route_generation) ? rawConn.route_generation : previous?.route_generation ?? 1;
  const reconcilingCommands = Array.isArray(payload?.pending_receipts) ? payload.pending_receipts.filter((r) => r?.status?.status === "unknown_awaiting_reconcile").map((r) => r.command_id) : previous?.reconciling_commands ?? [];
  return Object.freeze({
    node_id: String(rawConn?.node_id ?? primaryNode?.node_id ?? previous?.node_id ?? "local"),
    workspace_id: String(rawConn?.workspace_id ?? state.workspace_id ?? previous?.workspace_id ?? "default"),
    route_generation: routeGeneration,
    phase,
    capabilities,
    remote_confirmed_watermark: rawConn?.remote_confirmed_watermark ?? previous?.remote_confirmed_watermark ?? null,
    sync_commits: rawConn?.sync_commits && typeof rawConn.sync_commits === "object" ? Object.freeze({ ...rawConn.sync_commits }) : previous?.sync_commits ?? Object.freeze({}),
    reconciling_commands: Object.freeze(reconcilingCommands),
    last_error: payload?.last_error ?? rawConn?.last_error ?? null,
    closed: false
  });
}
function describeHostCapabilities(connection, { readOnly = false } = {}) {
  const phase = connection?.phase ?? "offline";
  const caps = connection?.capabilities ?? {
    local_library: false,
    local_management: false,
    remote_media: false,
    remote_management: false,
    search_ready: false,
    library_panel: false,
    command_receipts: false,
    job_results: false
  };
  let canQueryLibrary = true;
  let libraryDisabledReason = null;
  if (phase === "unauthorized") {
    canQueryLibrary = false;
    libraryDisabledReason = "Unauthorized — grant workspace access in Trove to browse library";
  } else if (phase === "daemon_unavailable") {
    canQueryLibrary = false;
    libraryDisabledReason = "Trove local daemon is unavailable — start Trove to browse library";
  } else if (phase !== "connected") {
    canQueryLibrary = false;
    libraryDisabledReason = "Disconnected from Trove native host — reconnect to browse library";
  } else if (caps.library_panel !== true) {
    canQueryLibrary = false;
    libraryDisabledReason = "Library rating via Native Messaging requires a host version supporting library_panel";
  }
  let canWriteRating = true;
  let writeDisabledReason = null;
  if (phase === "unauthorized") {
    canWriteRating = false;
    writeDisabledReason = "Unauthorized — grant workspace access in Trove to rate works";
  } else if (phase === "daemon_unavailable") {
    canWriteRating = false;
    writeDisabledReason = "Trove local daemon is unavailable — start Trove to rate works";
  } else if (phase !== "connected") {
    canWriteRating = false;
    writeDisabledReason = "Disconnected from Trove native host — reconnect to rate works";
  } else if (caps.library_panel !== true) {
    canWriteRating = false;
    writeDisabledReason = "Library rating via Native Messaging requires a host version supporting library_panel";
  } else if (readOnly || !caps.local_library) {
    canWriteRating = false;
    writeDisabledReason = "Read-only connection — rating writes are disabled";
  }
  let canControlJobs = true;
  let controlDisabledReason = null;
  if (phase === "unauthorized") {
    canControlJobs = false;
    controlDisabledReason = "Unauthorized — management access is required to control jobs";
  } else if (phase === "daemon_unavailable") {
    canControlJobs = false;
    controlDisabledReason = "Trove local daemon is unavailable";
  } else if (phase !== "connected") {
    canControlJobs = false;
    controlDisabledReason = "Disconnected from Trove native host — job controls disabled";
  } else if (!caps.local_management && !caps.remote_management) {
    canControlJobs = false;
    controlDisabledReason = "Host lacks management capability to control jobs";
  }
  let canViewJobResults = true;
  let jobResultsDisabledReason = null;
  if (phase === "unauthorized") {
    canViewJobResults = false;
    jobResultsDisabledReason = "Unauthorized — workspace access is required to view batch results";
  } else if (phase === "daemon_unavailable") {
    canViewJobResults = false;
    jobResultsDisabledReason = "Trove local daemon is unavailable — batch results unavailable";
  } else if (phase !== "connected") {
    canViewJobResults = false;
    jobResultsDisabledReason = "Disconnected from Trove native host — batch results unavailable";
  } else if (caps.job_results !== true) {
    canViewJobResults = false;
    jobResultsDisabledReason = "Batch results via Native Messaging requires a host version supporting job_results";
  }
  const canReconcileReceipts = phase === "connected" && caps.command_receipts === true;
  const commandReceiptsDisabledReason = canReconcileReceipts ? null : phase !== "connected" ? "Disconnected from Trove native host — command receipt queries unavailable" : "Command receipt queries via Native Messaging require a host version supporting command_receipts";
  return Object.freeze({
    canQueryLibrary,
    libraryDisabledReason,
    canWriteRating,
    writeDisabledReason,
    canControlJobs,
    controlDisabledReason,
    canViewJobResults,
    jobResultsDisabledReason,
    canReconcileReceipts,
    commandReceiptsDisabledReason
  });
}
function recordTerminalJobInCache(cache, row) {
  if (!cache || !row || !isTerminalState(row.progress?.state))
    return;
  const key = formatJobIdentityKey(row);
  cache.delete(key);
  cache.set(key, row);
  while (cache.size > MAX_TERMINAL_JOB_CACHE) {
    const oldest = cache.keys().next().value;
    cache.delete(oldest);
  }
}
function lookupTerminalJobInCache(cache, { node_id, workspace_id, namespace, run_command_id }) {
  if (!cache || !run_command_id)
    return null;
  const exactKey = formatJobIdentityKey({ node_id, workspace_id, namespace, run_command_id });
  const exact = cache.get(exactKey);
  if (exact)
    return exact;
  for (const row of cache.values()) {
    if (row.node_id === node_id && row.run_command_id === run_command_id) {
      if (!workspace_id || row.workspace_id === workspace_id)
        return row;
    }
  }
  return null;
}
function projectBridgeStateToActivitySnapshot(payload, previous = null, { authoritativeReset = false, resetTargetPagination = false, terminalJobCache = null } = {}) {
  const state = payload?.state && typeof payload.state === "object" ? payload.state : {};
  const primaryNode = resolvePrimaryNode(state);
  const disconnected = !Boolean(payload?.connected) || state.host_connected === false || Boolean(payload?.stale);
  const workspaceId = String(state.workspace_id ?? previous?.workspace_id ?? "default");
  const nodeId = String(primaryNode?.node_id ?? previous?.node_id ?? "local");
  const previousById = new Map;
  const previousByNodeCmd = new Map;
  for (const row of previous?.jobs ?? []) {
    previousById.set(formatJobIdentityKey(row), row);
    previousByNodeCmd.set(formatJobTargetKey(row.node_id, row.run_command_id), row);
    if (terminalJobCache && isTerminalState(row.progress?.state)) {
      recordTerminalJobInCache(terminalJobCache, row);
    }
  }
  const projectedJobs = [];
  const seenKeys = new Set;
  const seenNodeCmdKeys = new Set;
  const rawJobs = Array.isArray(state.jobs) ? state.jobs : [];
  for (const rawJob of rawJobs) {
    if (!rawJob || typeof rawJob !== "object")
      continue;
    const id = String(rawJob.run_command_id ?? rawJob.command_id ?? "");
    if (!id)
      continue;
    const jobNodeId = String(rawJob.node_id ?? nodeId);
    const jobWorkspaceId = typeof rawJob.workspace_id === "string" && rawJob.workspace_id ? rawJob.workspace_id : workspaceId;
    const jobNamespace = typeof rawJob.namespace === "string" && rawJob.namespace ? rawJob.namespace : "import";
    const fullKey = formatJobIdentityKey({
      node_id: jobNodeId,
      workspace_id: jobWorkspaceId,
      namespace: jobNamespace,
      run_command_id: id
    });
    if (seenKeys.has(fullKey))
      continue;
    seenKeys.add(fullKey);
    seenNodeCmdKeys.add(formatJobTargetKey(jobNodeId, id));
    const projected = projectBridgeJobToJobRowState(rawJob, {
      disconnected,
      workspaceId: jobWorkspaceId,
      previousRow: previousById.get(fullKey) ?? null,
      authoritativeReset,
      resetTargetPagination
    });
    if (terminalJobCache && isTerminalState(projected.progress.state)) {
      recordTerminalJobInCache(terminalJobCache, projected);
    }
    projectedJobs.push(projected);
  }
  const captureBatches = Array.isArray(payload?.capture_batches) ? payload.capture_batches : [];
  for (const batch of captureBatches) {
    for (const entry of batch?.entries ?? []) {
      for (const command of entry?.commands ?? []) {
        if (!command?.command_id)
          continue;
        const targetNodeId = String(batch.target_node_id ?? nodeId);
        const batchWorkspaceId = typeof batch.workspace_id === "string" && batch.workspace_id ? batch.workspace_id : workspaceId;
        const batchNamespace = typeof batch.namespace === "string" && batch.namespace ? batch.namespace : "import";
        const fullKey = formatJobIdentityKey({
          node_id: targetNodeId,
          workspace_id: batchWorkspaceId,
          namespace: batchNamespace,
          run_command_id: command.command_id
        });
        const nodeCmdKey = formatJobTargetKey(targetNodeId, command.command_id);
        if (seenKeys.has(fullKey) || seenNodeCmdKeys.has(nodeCmdKey))
          continue;
        seenKeys.add(fullKey);
        seenNodeCmdKeys.add(nodeCmdKey);
        const prevRow = previousById.get(fullKey) ?? previousByNodeCmd.get(nodeCmdKey) ?? null;
        const cachedTerminal = lookupTerminalJobInCache(terminalJobCache, {
          node_id: targetNodeId,
          workspace_id: batchWorkspaceId,
          namespace: batchNamespace,
          run_command_id: command.command_id
        }) ?? (prevRow && isTerminalState(prevRow.progress?.state) ? prevRow : null);
        if (cachedTerminal) {
          const taggedTerminal = cachedTerminal.origin === "capture" ? cachedTerminal : Object.freeze({ ...cachedTerminal, origin: "capture" });
          recordTerminalJobInCache(terminalJobCache, taggedTerminal);
          projectedJobs.push(taggedTerminal);
          continue;
        }
        const stateTag = command.admission === "rejected" ? "failed" : command.cancellation === "cancelled" ? "cancelled" : "pending";
        const projected = projectBridgeJobToJobRowState({
          command_id: command.command_id,
          node_id: targetNodeId,
          workspace_id: batchWorkspaceId,
          namespace: batchNamespace,
          provider: "trove.browser",
          title: `Browser import · #${(command.ordinals ?? []).join(",") || "1"}`,
          origin: "capture",
          state: stateTag,
          phase: stateTag === "pending" ? "queued" : stateTag,
          waiting_reason: disconnected ? "disconnected" : stateTag === "pending" ? "queued" : "none",
          updated_at_ms: batch.clicked_at_ms ?? 0,
          error_id: command.error_id ?? null
        }, {
          disconnected,
          workspaceId: batchWorkspaceId,
          previousRow: prevRow,
          authoritativeReset
        });
        if (terminalJobCache && isTerminalState(projected.progress.state)) {
          recordTerminalJobInCache(terminalJobCache, projected);
        }
        projectedJobs.push(projected);
      }
    }
  }
  const activeCount = projectedJobs.filter((j) => ACTIVE_JOB_STATES.has(j.progress.state)).length;
  const hasError = projectedJobs.some((j) => j.progress.state === "failed" || Boolean(j.error_id));
  let viewThisBatch = previous?.view_this_batch ?? null;
  if (state.view_this_batch !== undefined) {
    viewThisBatch = state.view_this_batch ? projectBatchSummaryToViewThisBatch(state.view_this_batch) : null;
  }
  return Object.freeze({
    node_id: nodeId,
    workspace_id: workspaceId,
    jobs: Object.freeze(projectedJobs),
    next_cursor: typeof state.jobs_next_cursor === "string" ? state.jobs_next_cursor : null,
    has_more: Boolean(state.jobs_has_more),
    badge: Object.freeze({
      active_count: activeCount,
      has_error: hasError
    }),
    active_observation_counts: Object.freeze(Object.fromEntries(projectedJobs.filter((j) => !isTerminalState(j.progress.state) && !j.progress.observation_stale).map((j) => [formatJobTargetKey(j.node_id, j.run_command_id), 1]))),
    view_this_batch: viewThisBatch,
    loading: false,
    last_error: payload?.activity_error ?? null,
    closed: false
  });
}
function sanitizePersistedReceipt(raw) {
  if (!raw || typeof raw !== "object")
    return null;
  if (typeof raw.command_id !== "string" || !raw.command_id || raw.command_id.length > 128)
    return null;
  if (typeof raw.action_key !== "string" || !raw.action_key || raw.action_key.length > 128)
    return null;
  if (typeof raw.target_entity_id !== "string" || !raw.target_entity_id || raw.target_entity_id.length > 256)
    return null;
  const category = ["read_nav", "work_write", "config_manage", "task_control"].includes(raw.category) ? raw.category : "work_write";
  const rawStatus = raw.status && typeof raw.status === "object" ? raw.status : null;
  let status;
  if (rawStatus?.status === "prepared") {
    status = Object.freeze({ status: "prepared" });
  } else if (rawStatus?.status === "dispatched") {
    status = Object.freeze({ status: "dispatched" });
  } else if (rawStatus?.status === "pending" || rawStatus?.status === "queued") {
    status = Object.freeze({ status: rawStatus.status });
  } else if (rawStatus?.status === "unknown_awaiting_reconcile") {
    status = Object.freeze({
      status: "unknown_awaiting_reconcile",
      reason: typeof rawStatus.reason === "string" && rawStatus.reason ? rawStatus.reason : "awaiting_reconcile",
      ...typeof rawStatus.observed_job_state === "string" && rawStatus.observed_job_state ? { observed_job_state: rawStatus.observed_job_state } : {}
    });
  } else {
    status = Object.freeze({ status: "unknown_awaiting_reconcile", reason: "restored_after_restart" });
  }
  const nodeId = typeof raw.node_id === "string" && raw.node_id ? raw.node_id : null;
  const workspaceId = typeof raw.workspace_id === "string" && raw.workspace_id ? raw.workspace_id : null;
  const namespace = typeof raw.namespace === "string" && raw.namespace ? raw.namespace : null;
  const isJobAction = category === "task_control" || raw.action_key.startsWith("job.");
  const runCommandId = typeof raw.run_command_id === "string" && raw.run_command_id ? raw.run_command_id : isJobAction ? raw.target_entity_id : null;
  const targetKey = typeof raw.target_key === "string" && raw.target_key ? raw.target_key : isJobAction && nodeId && runCommandId ? formatJobTargetKey(nodeId, runCommandId) : raw.target_entity_id;
  const rawFrozen = raw.frozen && typeof raw.frozen === "object" ? raw.frozen : {};
  const frozen = Object.freeze({
    target_entity_id: raw.target_entity_id,
    target_key: targetKey,
    ...isJobAction && nodeId && runCommandId ? {
      job_identity: Object.freeze({
        node_id: nodeId,
        workspace_id: workspaceId ?? "default",
        namespace: namespace ?? "import",
        run_command_id: runCommandId
      })
    } : {},
    binding_id: typeof rawFrozen.binding_id === "string" ? rawFrozen.binding_id : null,
    expected_version: rawFrozen.expected_version != null ? normalizeVersionFrontier(rawFrozen.expected_version) : null,
    params: rawFrozen.params ?? {},
    previous_rating100: rawFrozen.previous_rating100 === undefined ? null : rawFrozen.previous_rating100,
    active_filter_may_exclude: Boolean(rawFrozen.active_filter_may_exclude)
  });
  const submittedAt = Number.isSafeInteger(raw.submitted_at_ms) ? raw.submitted_at_ms : Number.isSafeInteger(raw.created_at_ms) ? raw.created_at_ms : 0;
  const updatedAt = Number.isSafeInteger(raw.updated_at_ms) ? raw.updated_at_ms : submittedAt;
  return Object.freeze({
    command_id: raw.command_id,
    category,
    action_key: raw.action_key,
    target_entity_id: raw.target_entity_id,
    target_key: targetKey,
    node_id: nodeId,
    workspace_id: workspaceId,
    namespace,
    run_command_id: runCommandId,
    frozen,
    idempotent_reconcilable: raw.idempotent_reconcilable !== false,
    status,
    submitted_at_ms: submittedAt,
    created_at_ms: submittedAt,
    updated_at_ms: updatedAt
  });
}
function normalizeWorkEntry(raw) {
  if (!raw || typeof raw !== "object")
    return null;
  const rowId = String(raw.row_id ?? raw.work_id ?? raw.file_id ?? raw.id ?? "");
  if (!rowId)
    return null;
  const workId = typeof raw.work_id === "string" && raw.work_id ? raw.work_id : null;
  const rating100 = raw.rating100 === null || raw.rating100 === undefined ? null : Number.isFinite(raw.rating100) ? Math.max(0, Math.min(100, Math.trunc(raw.rating100))) : null;
  const lockedFields = Array.isArray(raw.locked_fields) ? raw.locked_fields.filter((f) => typeof f === "string") : [];
  const candidates = Array.isArray(raw.candidates) ? raw.candidates.filter((c) => c && typeof c === "object" && typeof c.work_id === "string").map((c) => Object.freeze({
    work_id: c.work_id,
    work_title: String(c.work_title ?? c.work_id),
    artifact_id: String(c.artifact_id ?? ""),
    binding_id: String(c.binding_id ?? ""),
    rating100: c.rating100 === null || c.rating100 === undefined ? null : Math.trunc(c.rating100),
    expected_version: c.expected_version != null ? normalizeVersionFrontier(c.expected_version) : null
  })) : [];
  return Object.freeze({
    row_id: rowId,
    item_id: typeof raw.item_id === "string" ? raw.item_id : null,
    work_id: workId,
    file_id: typeof raw.file_id === "string" ? raw.file_id : null,
    title: String(raw.title ?? workId ?? rowId),
    subtitle: typeof raw.subtitle === "string" ? raw.subtitle : null,
    source_provider: typeof raw.source_provider === "string" ? raw.source_provider : null,
    media_count: Number.isSafeInteger(raw.media_count) ? raw.media_count : 1,
    rating100,
    locked_fields: Object.freeze(lockedFields),
    expected_version: raw.expected_version != null ? normalizeVersionFrontier(raw.expected_version) : null,
    orphan_file: Boolean(raw.orphan_file || !workId && raw.file_id && candidates.length === 0),
    candidates: Object.freeze(candidates),
    members: Object.freeze(Array.isArray(raw.members) ? raw.members : []),
    relations: Object.freeze(Array.isArray(raw.relations) ? raw.relations : []),
    fields: Object.freeze(Array.isArray(raw.fields) ? raw.fields : []),
    badges: Object.freeze(Array.isArray(raw.badges) ? raw.badges : [])
  });
}
function matchesRatingFilter(entry, filterMode) {
  if (!entry)
    return false;
  const rating = entry.rating100;
  switch (filterMode) {
    case "unrated":
      return rating === null || rating === undefined;
    case "rated":
      return rating !== null && rating !== undefined;
    case "min_4_stars":
      return typeof rating === "number" && rating >= 80;
    case "all":
    default:
      return true;
  }
}
function buildViewRow(entry, canWriteRating, writeDisabledReason) {
  const fields = [];
  if (entry.rating100 !== null && entry.rating100 !== undefined) {
    fields.push(Object.freeze({
      key: "work.rating100",
      format: "rating",
      value: Object.freeze({ kind: "rating100", value: entry.rating100 })
    }));
  } else {
    fields.push(Object.freeze({
      key: "work.rating100",
      format: "rating",
      value: Object.freeze({ kind: "empty" })
    }));
  }
  fields.push(Object.freeze({
    key: "work.mediaCount",
    format: "number",
    value: Object.freeze({ kind: "integer", value: entry.media_count })
  }));
  for (const extra of entry.fields) {
    if (extra && extra.key && extra.key !== "work.rating100" && extra.key !== "work.mediaCount") {
      fields.push(extra);
    }
  }
  const isLocked = entry.locked_fields.includes("rating100");
  const isAmbiguous = entry.candidates.length > 1;
  const canRateRow = Boolean(canWriteRating && entry.work_id && !entry.orphan_file && !isAmbiguous && !isLocked);
  let rowRateDisabledReason = null;
  if (!canWriteRating)
    rowRateDisabledReason = writeDisabledReason;
  else if (isLocked)
    rowRateDisabledReason = "Rating field is locked";
  else if (entry.orphan_file)
    rowRateDisabledReason = "Orphan file has no Work binding";
  else if (isAmbiguous)
    rowRateDisabledReason = "Select a specific Work in Inspector before rating";
  return Object.freeze({
    row_id: entry.row_id,
    item_id: entry.item_id,
    work_id: entry.work_id,
    title: entry.title,
    subtitle: entry.subtitle ?? (entry.source_provider ? `${entry.source_provider} · ${entry.media_count} items` : `${entry.media_count} items`),
    fields: Object.freeze(fields),
    badges: entry.badges,
    current_rating100: entry.rating100 ?? null,
    work_version: entry.expected_version ?? null,
    available_actions: Object.freeze([
      Object.freeze({
        key: "work.rate",
        scope: "row",
        enabled: canRateRow,
        disabled_reason: rowRateDisabledReason,
        input: "stars"
      })
    ])
  });
}
function buildInspectorSnapshot(entry, { generation, chosenWorkByRow, canWriteRating, writeDisabledReason, connectionPhase }) {
  if (connectionPhase === "unauthorized") {
    return Object.freeze({
      generation,
      phase: Object.freeze({ phase: "permission_denied" }),
      target: null,
      detail: null,
      can_preview: false,
      can_rate: false,
      rating_disabled_reason: "Unauthorized"
    });
  }
  if (!entry) {
    return Object.freeze({
      generation,
      phase: Object.freeze({ phase: "empty" }),
      target: null,
      detail: null,
      can_preview: false,
      can_rate: false,
      rating_disabled_reason: "no_selection"
    });
  }
  let disambiguation;
  let effectiveRating100 = entry.rating100;
  let effectiveExpectedVersion = entry.expected_version;
  let canRate = true;
  let ratingDisabledReason = null;
  if (entry.candidates.length > 1) {
    const chosenWorkId = chosenWorkByRow.get(entry.row_id) ?? null;
    const chosenCandidate = chosenWorkId ? entry.candidates.find((c) => c.work_id === chosenWorkId) ?? null : null;
    disambiguation = Object.freeze({
      kind: "ambiguous_multi_work",
      file_id: entry.file_id ?? entry.row_id,
      candidates: entry.candidates,
      chosen_work_id: chosenCandidate?.work_id ?? null
    });
    if (chosenCandidate) {
      effectiveRating100 = chosenCandidate.rating100;
      effectiveExpectedVersion = chosenCandidate.expected_version ?? entry.expected_version;
    } else {
      canRate = false;
      ratingDisabledReason = "select_work_to_disambiguate";
    }
  } else if (entry.orphan_file || !entry.work_id) {
    disambiguation = Object.freeze({
      kind: "orphan_file",
      file_id: entry.file_id ?? entry.row_id
    });
    canRate = false;
    ratingDisabledReason = "orphan_file_no_work";
  } else {
    disambiguation = Object.freeze({
      kind: "single_work",
      work_id: entry.work_id,
      work_title: entry.title,
      rating100: entry.rating100
    });
  }
  if (entry.locked_fields.includes("rating100")) {
    canRate = false;
    ratingDisabledReason = "rating100_locked";
  } else if (!canWriteRating) {
    canRate = false;
    ratingDisabledReason = writeDisabledReason ?? "Rating unavailable";
  }
  return Object.freeze({
    generation,
    phase: Object.freeze({ phase: "ready" }),
    target: Object.freeze({
      row_id: entry.row_id,
      item_id: entry.item_id,
      work_id: disambiguation.kind === "single_work" ? disambiguation.work_id : disambiguation.kind === "ambiguous_multi_work" ? disambiguation.chosen_work_id : null,
      file_id: entry.file_id
    }),
    detail: Object.freeze({
      title: entry.title,
      source_provider: entry.source_provider,
      media_count: entry.media_count,
      rating100: effectiveRating100,
      locked_fields: entry.locked_fields,
      fields: entry.fields,
      relations: entry.relations,
      members: entry.members,
      disambiguation,
      expected_version: effectiveExpectedVersion
    }),
    can_preview: true,
    can_rate: canRate,
    rating_disabled_reason: ratingDisabledReason
  });
}
function buildActionCenterSnapshot(pendingMap, settledMap, latestUndo, { readOnlyCeiling = false } = {}) {
  const commands = {};
  const activeByEntity = {};
  let unresolvedCount = 0;
  for (const [id, rec] of settledMap.entries()) {
    commands[id] = rec;
  }
  for (const [id, rec] of pendingMap.entries()) {
    commands[id] = rec;
    const s = rec.status.status;
    if (s === "prepared" || s === "dispatched" || s === "queued" || s === "pending" || s === "unknown_awaiting_reconcile") {
      unresolvedCount += 1;
      if (s !== "prepared") {
        activeByEntity[rec.target_key ?? rec.target_entity_id] = id;
      }
    }
  }
  return Object.freeze({
    commands: Object.freeze(commands),
    active_by_entity: Object.freeze(activeByEntity),
    unresolved_count: unresolvedCount,
    latest_undo: latestUndo ?? null,
    read_only_ceiling: Boolean(readOnlyCeiling),
    closed: false
  });
}
function initialConnectionSnapshot() {
  return Object.freeze({
    node_id: "local",
    workspace_id: "default",
    route_generation: 1,
    phase: "connecting",
    capabilities: Object.freeze({
      local_library: false,
      local_management: false,
      remote_media: false,
      remote_management: false,
      search_ready: false,
      library_panel: false,
      command_receipts: false,
      job_results: false
    }),
    remote_confirmed_watermark: null,
    sync_commits: Object.freeze({}),
    reconciling_commands: Object.freeze([]),
    last_error: null,
    closed: false
  });
}
function initialActivitySnapshot() {
  return Object.freeze({
    node_id: "local",
    workspace_id: "default",
    jobs: Object.freeze([]),
    next_cursor: null,
    has_more: false,
    badge: Object.freeze({ active_count: 0, has_error: false }),
    active_observation_counts: Object.freeze({}),
    view_this_batch: null,
    loading: false,
    last_error: null,
    closed: false
  });
}
function initialViewSnapshot() {
  return Object.freeze({
    session_id: "ext-sidepanel-works",
    view_id: "recent_imports",
    title: "Library Works",
    source_kind: "works",
    generation: 1,
    revision: 0,
    read_version: null,
    phase: Object.freeze({ phase: "idle" }),
    capabilities: Object.freeze({
      can_search: false,
      can_rate: false,
      can_edit_view: false,
      can_rerandomize: false,
      supported_layouts: Object.freeze(["list", "gallery"])
    }),
    read_only_ceiling: true,
    layout: "list",
    sections: Object.freeze([]),
    rows: Object.freeze([]),
    selection: null,
    anchor: null,
    has_previous: false,
    has_next: false,
    resident_page_count: 1,
    total_rows: 0,
    pending_actions: Object.freeze([]),
    refresh_notice: null,
    search: Object.freeze({
      is_active: false,
      input_expanded: false,
      query_text: "",
      readiness: "ready",
      restore_context: null
    }),
    column_navigator: null,
    list_columns: Object.freeze({
      is_compact: true,
      show_sticky_header: false,
      available_width: 340,
      min_wide_width: 600,
      visible_columns: Object.freeze([]),
      overflow_to_inspector: Object.freeze([])
    }),
    resolved_media: null,
    media_error: null
  });
}
function initialInspectorSnapshot() {
  return Object.freeze({
    generation: 1,
    phase: Object.freeze({ phase: "empty" }),
    target: null,
    detail: null,
    can_preview: false,
    can_rate: false,
    rating_disabled_reason: "no_selection"
  });
}
function initialActionsSnapshot() {
  return Object.freeze({
    commands: Object.freeze({}),
    active_by_entity: Object.freeze({}),
    unresolved_count: 0,
    latest_undo: null,
    read_only_ceiling: true,
    closed: false
  });
}
function createExtensionPanelBridge({
  api = globalThis.chrome,
  isSidePanel = false,
  createCommandId = uuidv7,
  now = Date.now,
  onOpenLibraryTab = null,
  reconnectBaseDelayMs = 150,
  reconnectMaxDelayMs = 5000,
  maxReconnectAttempts = 10
} = {}) {
  const connectionStore = createSnapshotStore(initialConnectionSnapshot());
  const activityStore = createSnapshotStore(initialActivitySnapshot());
  const viewStore = createSnapshotStore(initialViewSnapshot());
  const inspectorStore = createSnapshotStore(initialInspectorSnapshot());
  const actionsStore = createSnapshotStore(initialActionsSnapshot());
  const metaStore = createSnapshotStore(Object.freeze({
    isSidePanel: Boolean(isSidePanel),
    activeRatingFilter: "all",
    batchFilterWorkIds: null,
    batchFilterRunCommandId: null,
    readOnly: false,
    capabilities: describeHostCapabilities(initialConnectionSnapshot()),
    lastResyncAtMs: null
  }));
  const pendingMirror = new Map;
  const inFlightLocalCommandIds = new Set;
  const journal = Object.freeze({
    get hydrated() {
      return true;
    },
    get size() {
      return pendingMirror.size;
    },
    has(commandId) {
      return pendingMirror.has(commandId);
    },
    get(commandId) {
      return pendingMirror.get(commandId) ?? null;
    },
    values() {
      return [...pendingMirror.values()];
    },
    findActiveByTarget(targetKeyOrEntityId) {
      if (!targetKeyOrEntityId)
        return null;
      for (const rec of pendingMirror.values()) {
        const s = rec.status?.status;
        if (s !== "dispatched" && s !== "unknown_awaiting_reconcile" && s !== "pending" && s !== "queued") {
          continue;
        }
        if (rec.target_key === targetKeyOrEntityId)
          return rec;
        if (rec.category !== "task_control" && rec.target_entity_id === targetKeyOrEntityId) {
          return rec;
        }
      }
      return null;
    }
  });
  const settledReceipts = new Map;
  const terminalJobCache = new Map;
  const inFlightTargetPageLoads = new Map;
  let targetPaginationEpoch = 0;
  let latestUndo = null;
  let destroyed = false;
  let panelPort = null;
  let reconnectTimer = null;
  let reconnectAttempt = 0;
  let currentIncarnationId = null;
  const retiredIncarnations = new Set;
  let latestRouteGeneration = 0;
  let lastAppliedRevision = -1;
  let lastRawPayload = null;
  let rawWorks = [];
  let searchReadiness = "ready";
  let libraryReadOnly = false;
  let viewLayout = "list";
  let viewRevision = 0;
  let viewGeneration = 1;
  let inspectorGeneration = 1;
  let selectedRowId = null;
  let activeRatingFilter = "all";
  let batchFilterWorkIds = null;
  let batchFilterRunCommandId = null;
  let searchState = Object.freeze({
    is_active: false,
    input_expanded: false,
    query_text: "",
    readiness: "ready",
    restore_context: null
  });
  const chosenWorkByRow = new Map;
  function clearReconnectTimer() {
    if (reconnectTimer !== null) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  }
  function schedulePortReconnect() {
    if (destroyed || panelPort || reconnectTimer !== null)
      return;
    if (typeof api?.runtime?.connect !== "function")
      return;
    if (reconnectAttempt >= maxReconnectAttempts)
      return;
    const delay = Math.min(reconnectMaxDelayMs, Math.max(1, reconnectBaseDelayMs * 2 ** reconnectAttempt));
    reconnectAttempt += 1;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (!destroyed && !panelPort) {
        connectSyncPort();
      }
    }, delay);
  }
  function acceptFrameOrder(frame, { isHandshake = false } = {}) {
    const incId = typeof frame?.worker_incarnation_id === "string" && frame.worker_incarnation_id ? frame.worker_incarnation_id : null;
    const routeGen = Number.isSafeInteger(frame?.route_generation) ? frame.route_generation : null;
    const rev = Number.isSafeInteger(frame?.revision) ? frame.revision : null;
    if (incId) {
      if (retiredIncarnations.has(incId)) {
        return { accepted: false, authoritativeReset: false };
      }
      if (currentIncarnationId !== null && incId !== currentIncarnationId) {
        if (!isHandshake) {
          return { accepted: false, authoritativeReset: false };
        }
        retiredIncarnations.add(currentIncarnationId);
        while (retiredIncarnations.size > 32) {
          const oldest = retiredIncarnations.values().next().value;
          retiredIncarnations.delete(oldest);
        }
        currentIncarnationId = incId;
        latestRouteGeneration = routeGen ?? 1;
        lastAppliedRevision = rev ?? 0;
        return { accepted: true, authoritativeReset: true };
      }
      if (currentIncarnationId === null) {
        if (isHandshake) {
          currentIncarnationId = incId;
          latestRouteGeneration = routeGen ?? 1;
          lastAppliedRevision = rev ?? 0;
          return { accepted: true, authoritativeReset: true };
        }
        if (latestRouteGeneration > 0) {
          return { accepted: false, authoritativeReset: false };
        }
        currentIncarnationId = incId;
        latestRouteGeneration = routeGen ?? 1;
        lastAppliedRevision = rev ?? 0;
        return { accepted: true, authoritativeReset: false };
      }
      if (routeGen !== null && routeGen < latestRouteGeneration) {
        return { accepted: false, authoritativeReset: false };
      }
      const effectiveGen = routeGen ?? latestRouteGeneration;
      if (effectiveGen === latestRouteGeneration && rev !== null && rev <= lastAppliedRevision) {
        return { accepted: false, authoritativeReset: false };
      }
      if (effectiveGen > latestRouteGeneration) {
        latestRouteGeneration = effectiveGen;
        lastAppliedRevision = rev ?? 0;
      } else if (rev !== null) {
        lastAppliedRevision = rev;
      }
      return { accepted: true, authoritativeReset: false };
    }
    if (routeGen !== null && routeGen < latestRouteGeneration) {
      return { accepted: false, authoritativeReset: false };
    }
    const effectiveGen = routeGen ?? latestRouteGeneration;
    if (effectiveGen === latestRouteGeneration && rev !== null && rev <= lastAppliedRevision) {
      return { accepted: false, authoritativeReset: false };
    }
    const isInitial = latestRouteGeneration === 0 && lastAppliedRevision < 0;
    if (effectiveGen > latestRouteGeneration) {
      latestRouteGeneration = effectiveGen;
      lastAppliedRevision = rev ?? 0;
    } else if (rev !== null) {
      lastAppliedRevision = rev;
    }
    return { accepted: true, authoritativeReset: isHandshake && isInitial };
  }
  function syncMeta() {
    const conn = connectionStore.getSnapshot();
    const capabilities = describeHostCapabilities(conn, { readOnly: libraryReadOnly });
    const prev = metaStore.getSnapshot();
    metaStore.setSnapshot(Object.freeze({
      ...prev,
      activeRatingFilter,
      batchFilterWorkIds,
      batchFilterRunCommandId,
      readOnly: libraryReadOnly,
      capabilities
    }));
    return capabilities;
  }
  function syncActionsStore() {
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    actionsStore.setSnapshot(buildActionCenterSnapshot(pendingMirror, settledReceipts, latestUndo, {
      readOnlyCeiling: Boolean(libraryReadOnly || !caps.canWriteRating)
    }));
  }
  function recomputeViewAndInspector() {
    const conn = connectionStore.getSnapshot();
    const capabilities = syncMeta();
    const q = searchState.is_active ? searchState.query_text.trim().toLowerCase() : "";
    let filtered = rawWorks.filter((entry) => matchesRatingFilter(entry, activeRatingFilter));
    if (Array.isArray(batchFilterWorkIds)) {
      const allowed = new Set(batchFilterWorkIds);
      filtered = filtered.filter((entry) => {
        if (entry.work_id && allowed.has(entry.work_id))
          return true;
        return entry.candidates.some((c) => allowed.has(c.work_id));
      });
    }
    if (q) {
      filtered = filtered.filter((entry) => {
        if (entry.title.toLowerCase().includes(q))
          return true;
        if (entry.subtitle?.toLowerCase().includes(q))
          return true;
        if (entry.source_provider?.toLowerCase().includes(q))
          return true;
        if (entry.work_id?.toLowerCase().includes(q))
          return true;
        return false;
      });
    }
    const rows = filtered.map((entry) => buildViewRow(entry, capabilities.canWriteRating, capabilities.writeDisabledReason));
    if (selectedRowId && !rawWorks.some((w) => w.row_id === selectedRowId)) {
      selectedRowId = rows[0]?.row_id ?? null;
    }
    let phase;
    if (conn.phase === "unauthorized") {
      phase = Object.freeze({ phase: "permission_denied" });
    } else if (conn.phase !== "connected" && conn.phase !== "connecting" && rawWorks.length === 0) {
      phase = Object.freeze({ phase: "disconnected" });
    } else if (searchState.is_active && searchReadiness === "preparing") {
      phase = Object.freeze({ phase: "index_preparing" });
    } else if (searchState.is_active && searchReadiness === "catching_up" && rows.length === 0) {
      phase = Object.freeze({ phase: "index_catching_up" });
    } else if (rows.length === 0) {
      phase = Object.freeze({ phase: "empty" });
    } else {
      phase = Object.freeze({ phase: "ready" });
    }
    const pendingActionIds = [...pendingMirror.keys()];
    viewRevision += 1;
    const title = batchFilterRunCommandId ? `Batch Works (${batchFilterWorkIds?.length ?? 0})` : "Library Works";
    viewStore.setSnapshot(Object.freeze({
      session_id: "ext-sidepanel-works",
      view_id: batchFilterRunCommandId ? `batch:${batchFilterRunCommandId}` : "recent_imports",
      title,
      source_kind: "works",
      generation: viewGeneration,
      revision: viewRevision,
      read_version: null,
      phase,
      capabilities: Object.freeze({
        can_search: capabilities.canQueryLibrary && conn.capabilities.search_ready,
        can_rate: capabilities.canWriteRating,
        can_edit_view: false,
        can_rerandomize: false,
        supported_layouts: Object.freeze(["list", "gallery"])
      }),
      read_only_ceiling: Boolean(libraryReadOnly || !capabilities.canWriteRating),
      layout: viewLayout,
      sections: Object.freeze([]),
      rows: Object.freeze(rows),
      selection: selectedRowId,
      anchor: selectedRowId ? Object.freeze({ row_id: selectedRowId }) : null,
      has_previous: false,
      has_next: false,
      resident_page_count: 1,
      total_rows: rows.length,
      pending_actions: Object.freeze(pendingActionIds),
      refresh_notice: null,
      search: Object.freeze({ ...searchState, readiness: searchReadiness }),
      column_navigator: null,
      list_columns: Object.freeze({
        is_compact: true,
        show_sticky_header: false,
        available_width: 340,
        min_wide_width: 600,
        visible_columns: Object.freeze([]),
        overflow_to_inspector: Object.freeze([])
      }),
      resolved_media: null,
      media_error: null
    }));
    const selectedEntry = selectedRowId ? rawWorks.find((w) => w.row_id === selectedRowId) ?? null : null;
    inspectorStore.setSnapshot(buildInspectorSnapshot(selectedEntry, {
      generation: inspectorGeneration,
      chosenWorkByRow,
      canWriteRating: capabilities.canWriteRating,
      writeDisabledReason: capabilities.writeDisabledReason,
      connectionPhase: conn.phase
    }));
  }
  function shouldApplyRatingVersion(currentVersion, nextVersion, requireStrictDominance) {
    const currMap = versionFrontierToMap(currentVersion);
    const nextMap = versionFrontierToMap(nextVersion);
    if (requireStrictDominance) {
      return versionFrontierStrictlyDominates(nextVersion, currentVersion);
    }
    if (currMap.size > 0 && nextMap.size > 0 && versionFrontierStrictlyDominates(currentVersion, nextVersion)) {
      return false;
    }
    return true;
  }
  function applyConfirmedWorkRatingLocally(workId, newRating100, newVersion, { requireStrictDominance = false } = {}) {
    let changed = false;
    rawWorks = rawWorks.map((entry) => {
      if (entry.work_id === workId) {
        if (!shouldApplyRatingVersion(entry.expected_version, newVersion, requireStrictDominance)) {
          return entry;
        }
        changed = true;
        return Object.freeze({
          ...entry,
          rating100: newRating100,
          expected_version: newVersion ?? entry.expected_version
        });
      }
      if (entry.candidates.some((c) => c.work_id === workId)) {
        let candidateChanged = false;
        const nextCandidates = entry.candidates.map((c) => {
          if (c.work_id !== workId)
            return c;
          const currentCandVersion = c.expected_version ?? entry.expected_version;
          if (!shouldApplyRatingVersion(currentCandVersion, newVersion, requireStrictDominance)) {
            return c;
          }
          candidateChanged = true;
          return Object.freeze({
            ...c,
            rating100: newRating100,
            expected_version: newVersion ?? c.expected_version
          });
        });
        if (candidateChanged) {
          changed = true;
          return Object.freeze({
            ...entry,
            candidates: Object.freeze(nextCandidates)
          });
        }
      }
      return entry;
    });
    if (changed) {
      recomputeViewAndInspector();
    }
    return changed;
  }
  function workMatchesConfirmedVersion(workId, confirmedVersion) {
    const confirmedMap = versionFrontierToMap(confirmedVersion);
    if (confirmedMap.size === 0)
      return true;
    const ctx = findWorkContext(workId);
    if (!ctx.entry)
      return true;
    const currentMap = versionFrontierToMap(ctx.expectedVersion);
    if (currentMap.size === 0)
      return true;
    return versionFrontiersEqual(ctx.expectedVersion, confirmedVersion);
  }
  function settleCommandRecord(commandId, statusObj, fallbackRecord = null, { fromAuthoritativeSnapshot = false } = {}) {
    const existing = pendingMirror.get(commandId) ?? settledReceipts.get(commandId) ?? fallbackRecord;
    if (!existing)
      return null;
    const settled = Object.freeze({
      ...existing,
      status: Object.freeze(statusObj),
      updated_at_ms: now()
    });
    settledReceipts.set(commandId, settled);
    while (settledReceipts.size > MAX_PENDING_UI_RECEIPTS) {
      const oldest = settledReceipts.keys().next().value;
      settledReceipts.delete(oldest);
    }
    if (statusObj.status === "succeeded" && statusObj.receipt) {
      const receipt = statusObj.receipt;
      let appliedLocally = false;
      if (existing.action_key === "work.rate" || existing.action_key === "work.clearRating" || existing.action_key === "work.undoRating") {
        const nextRating = receipt.rating_cleared ? null : receipt.new_rating100 !== undefined ? receipt.new_rating100 : null;
        const nextVersion = receipt.confirmed_version != null ? normalizeVersionFrontier(receipt.confirmed_version) : null;
        appliedLocally = applyConfirmedWorkRatingLocally(existing.target_entity_id, nextRating, nextVersion, { requireStrictDominance: fromAuthoritativeSnapshot });
      }
      if (receipt.undo_token) {
        const normalizedConfirmed = normalizeVersionFrontier(receipt.undo_token.confirmed_version);
        const undoMatchesCurrent = !fromAuthoritativeSnapshot || appliedLocally || workMatchesConfirmedVersion(receipt.undo_token.work_id, normalizedConfirmed);
        if (undoMatchesCurrent) {
          latestUndo = Object.freeze({
            ...receipt.undo_token,
            confirmed_version: normalizedConfirmed
          });
        }
      }
    }
    return settled;
  }
  function syncPendingMirrorFromPayload(payload, authoritative, { hasAuthoritativeLibraryWorks = false } = {}) {
    if (Array.isArray(payload.settled_receipts)) {
      for (const settled of payload.settled_receipts) {
        if (!settled?.command_id || !settled?.status)
          continue;
        pendingMirror.delete(settled.command_id);
        const existingSettled = settledReceipts.get(settled.command_id);
        if (existingSettled && existingSettled.status?.status === settled.status?.status) {
          continue;
        }
        settleCommandRecord(settled.command_id, settled.status, settled, {
          fromAuthoritativeSnapshot: hasAuthoritativeLibraryWorks
        });
      }
    }
    if (Array.isArray(payload.pending_receipts)) {
      const serverPendingIds = new Set;
      for (const pending of payload.pending_receipts) {
        const sanitized = sanitizePersistedReceipt(pending);
        if (!sanitized)
          continue;
        serverPendingIds.add(sanitized.command_id);
        pendingMirror.set(sanitized.command_id, sanitized);
      }
      if (authoritative || payload.pending_receipts_authoritative === true) {
        for (const existingId of [...pendingMirror.keys()]) {
          if (!serverPendingIds.has(existingId)) {
            pendingMirror.delete(existingId);
          }
        }
      }
    }
  }
  async function markDisconnected(reason = "native_port_disconnected", incomingFrameOrGen = null) {
    if (incomingFrameOrGen && typeof incomingFrameOrGen === "object") {
      const order = acceptFrameOrder(incomingFrameOrGen, { isHandshake: false });
      if (!order.accepted)
        return false;
    } else if (Number.isSafeInteger(incomingFrameOrGen)) {
      if (incomingFrameOrGen < latestRouteGeneration)
        return false;
      latestRouteGeneration = incomingFrameOrGen;
    }
    const atMs = now();
    targetPaginationEpoch += 1;
    inFlightTargetPageLoads.clear();
    const prevConn = connectionStore.getSnapshot();
    const effectiveGen = Math.max(latestRouteGeneration, prevConn.route_generation);
    const baseState = incomingFrameOrGen && typeof incomingFrameOrGen === "object" && incomingFrameOrGen.state ? incomingFrameOrGen.state : lastRawPayload?.state;
    const staleBridgeState = markBridgeStateJobsStale(baseState, "disconnected", atMs);
    lastRawPayload = {
      ...lastRawPayload ?? {},
      ...incomingFrameOrGen && typeof incomingFrameOrGen === "object" ? incomingFrameOrGen : {},
      connected: false,
      connecting: false,
      stale: true,
      route_generation: effectiveGen,
      state: staleBridgeState
    };
    const nextConn = projectBridgeStateToConnectionSnapshot(lastRawPayload, prevConn);
    connectionStore.setSnapshot(nextConn);
    const nextActivity = projectBridgeStateToActivitySnapshot(lastRawPayload, activityStore.getSnapshot(), { authoritativeReset: false, terminalJobCache });
    activityStore.setSnapshot(nextActivity);
    if (incomingFrameOrGen && typeof incomingFrameOrGen === "object") {
      syncPendingMirrorFromPayload(incomingFrameOrGen, false);
    }
    for (const [id, rec] of pendingMirror.entries()) {
      const s = rec.status.status;
      if (s === "dispatched" || s === "pending" || s === "queued") {
        pendingMirror.set(id, Object.freeze({
          ...rec,
          status: Object.freeze({ status: "unknown_awaiting_reconcile", reason }),
          updated_at_ms: atMs
        }));
      }
    }
    syncActionsStore();
    recomputeViewAndInspector();
    return true;
  }
  async function applyFullSnapshot(payload, { isHandshake = payload?.type === "panel_handshake" } = {}) {
    if (!payload || typeof payload !== "object")
      return false;
    const prevRouteGen = latestRouteGeneration;
    const order = acceptFrameOrder(payload, { isHandshake: Boolean(isHandshake) });
    if (!order.accepted) {
      return false;
    }
    const { authoritativeReset } = order;
    const routeGenAdvanced = prevRouteGen > 0 && latestRouteGeneration > prevRouteGen;
    if (isHandshake) {
      reconnectAttempt = 0;
      clearReconnectTimer();
    }
    lastRawPayload = payload;
    const state = payload.state && typeof payload.state === "object" ? payload.state : {};
    let hasAuthoritativeLibraryWorks = false;
    if (state.library && typeof state.library === "object") {
      libraryReadOnly = Boolean(state.library.read_only);
      if (typeof state.library.search_readiness === "string") {
        searchReadiness = state.library.search_readiness;
      }
      if (Array.isArray(state.library.works)) {
        hasAuthoritativeLibraryWorks = true;
        rawWorks = state.library.works.map(normalizeWorkEntry).filter(Boolean);
        if (!selectedRowId && rawWorks.length > 0) {
          selectedRowId = rawWorks[0].row_id;
        }
        if (latestUndo && !workMatchesConfirmedVersion(latestUndo.work_id, latestUndo.confirmed_version)) {
          latestUndo = null;
        }
      }
    }
    const prevConn = connectionStore.getSnapshot();
    const nextConn = projectBridgeStateToConnectionSnapshot(payload, prevConn);
    connectionStore.setSnapshot(nextConn);
    const reconnectedFromOffline = !authoritativeReset && nextConn.phase === "connected" && (prevConn.phase === "offline" || prevConn.phase === "reconnecting" || prevConn.phase === "daemon_unavailable" || prevConn.phase === "unauthorized");
    const resetTargetPagination = Boolean(authoritativeReset || reconnectedFromOffline || routeGenAdvanced && nextConn.phase === "connected");
    if (resetTargetPagination) {
      targetPaginationEpoch += 1;
      inFlightTargetPageLoads.clear();
    }
    const nextActivity = projectBridgeStateToActivitySnapshot(payload, activityStore.getSnapshot(), { authoritativeReset, resetTargetPagination, terminalJobCache });
    activityStore.setSnapshot(nextActivity);
    syncPendingMirrorFromPayload(payload, authoritativeReset, { hasAuthoritativeLibraryWorks });
    syncActionsStore();
    recomputeViewAndInspector();
    metaStore.updateSnapshot((prev) => Object.freeze({ ...prev, lastResyncAtMs: now() }));
    return true;
  }
  async function sendRuntimeMessage(message) {
    if (typeof api?.runtime?.sendMessage !== "function")
      return null;
    try {
      return await api.runtime.sendMessage(message);
    } catch {
      return null;
    }
  }
  async function resync({ reconnect = true } = {}) {
    if (!panelPort && !destroyed) {
      connectSyncPort();
    }
    const reply = await sendRuntimeMessage({
      type: "panel_resync",
      reconnect
    });
    if (reply && reply.ok === true) {
      await applyFullSnapshot(reply, { isHandshake: reply.type === "panel_handshake" || currentIncarnationId === null });
      return reply;
    }
    const fallback = await sendRuntimeMessage({ type: "bridge_snapshot" });
    if (fallback && typeof fallback === "object") {
      await applyFullSnapshot({
        type: "panel_handshake",
        ok: true,
        connected: Boolean(fallback.connected),
        connecting: Boolean(fallback.connecting),
        stale: !Boolean(fallback.connected) || fallback.state?.host_connected === false,
        state: fallback.state ?? { host_connected: false, nodes: [], preferences: {}, jobs: [] },
        capture_batches: fallback.capture_batches ?? [],
        relay_imports: fallback.relay_imports ?? [],
        unconfirmed: fallback.unconfirmed ?? []
      }, { isHandshake: currentIncarnationId === null });
      return fallback;
    }
    await markDisconnected("panel_resync_failed");
    return null;
  }
  async function reloadConflict(workId = null, commandId = null) {
    const reply = await resync({ reconnect: true });
    if (reply && (reply.ok === true || reply.connected === true)) {
      const dismissedIds = [];
      for (const [id, rec] of settledReceipts.entries()) {
        if (rec.status?.status !== "failed")
          continue;
        const code = rec.status.error?.code;
        if (code !== "conflict" && code !== "version_changed")
          continue;
        const matchesCommand = typeof commandId === "string" && commandId.length > 0 && id === commandId;
        const matchesWork = typeof workId === "string" && workId.length > 0 && rec.target_entity_id === workId;
        const matchesAny = !commandId && !workId;
        if (matchesCommand || matchesWork || matchesAny) {
          dismissedIds.push(id);
        }
      }
      if (dismissedIds.length > 0) {
        for (const id of dismissedIds) {
          settledReceipts.delete(id);
          await sendRuntimeMessage({ type: "panel_dismiss_receipt", command_id: id });
        }
        syncActionsStore();
      }
    }
    return reply;
  }
  async function dispatchPanelCommand({
    commandId = createCommandId(),
    category = "work_write",
    actionKey,
    targetEntityId,
    targetKey = null,
    bindingId = null,
    expectedVersion = null,
    previousRating100 = null,
    params = {},
    activeFilterMayExclude = false,
    idempotentReconcilable = true,
    nativeAction,
    nodeId = null,
    workspaceId = null,
    namespace = null,
    runCommandId = null
  }) {
    const isJobAction = category === "task_control" || typeof actionKey === "string" && actionKey.startsWith("job.");
    const resolvedRunCommandId = runCommandId ?? (isJobAction ? targetEntityId : null);
    const resolvedTargetKey = targetKey ?? (isJobAction && nodeId && resolvedRunCommandId ? formatJobTargetKey(nodeId, resolvedRunCommandId) : targetEntityId);
    if (inFlightLocalCommandIds.has(commandId)) {
      const existing = pendingMirror.get(commandId) ?? null;
      return { ok: true, deduplicated: true, command_id: commandId, record: existing };
    }
    const existingSettled = settledReceipts.get(commandId);
    if (existingSettled) {
      return {
        ok: existingSettled.status.status === "succeeded",
        deduplicated: true,
        command_id: commandId,
        record: existingSettled
      };
    }
    const existingPending = pendingMirror.get(commandId);
    if (existingPending && (existingPending.status.status === "dispatched" || existingPending.status.status === "unknown_awaiting_reconcile" || existingPending.status.status === "pending")) {
      return { ok: true, deduplicated: true, command_id: commandId, record: existingPending };
    }
    const existingTarget = journal.findActiveByTarget(resolvedTargetKey);
    if (existingTarget && existingTarget.command_id !== commandId) {
      return {
        ok: false,
        deduplicated: true,
        command_id: existingTarget.command_id,
        record: existingTarget
      };
    }
    const submittedAt = now();
    const normalizedVersion = expectedVersion != null ? normalizeVersionFrontier(expectedVersion) : null;
    const optimisticRecord = sanitizePersistedReceipt({
      command_id: commandId,
      category,
      action_key: actionKey,
      target_entity_id: targetEntityId,
      target_key: resolvedTargetKey,
      node_id: nodeId ?? (isJobAction ? null : connectionStore.getSnapshot().node_id),
      workspace_id: workspaceId ?? connectionStore.getSnapshot().workspace_id,
      namespace: namespace ?? (isJobAction ? "import" : null),
      run_command_id: resolvedRunCommandId,
      frozen: {
        target_entity_id: targetEntityId,
        target_key: resolvedTargetKey,
        binding_id: bindingId,
        expected_version: normalizedVersion,
        params,
        previous_rating100: previousRating100,
        active_filter_may_exclude: activeFilterMayExclude
      },
      idempotent_reconcilable: idempotentReconcilable,
      status: { status: "prepared" },
      submitted_at_ms: submittedAt,
      updated_at_ms: submittedAt
    });
    inFlightLocalCommandIds.add(commandId);
    if (optimisticRecord) {
      pendingMirror.set(commandId, optimisticRecord);
      syncActionsStore();
      recomputeViewAndInspector();
    }
    let reply;
    try {
      reply = await sendRuntimeMessage({
        type: "panel_command",
        command_id: commandId,
        category,
        action_key: actionKey,
        target_entity_id: targetEntityId,
        target_key: resolvedTargetKey,
        node_id: optimisticRecord?.node_id ?? nodeId,
        workspace_id: optimisticRecord?.workspace_id ?? workspaceId,
        namespace: optimisticRecord?.namespace ?? namespace,
        run_command_id: resolvedRunCommandId,
        frozen: optimisticRecord?.frozen ?? {
          target_entity_id: targetEntityId,
          target_key: resolvedTargetKey,
          binding_id: bindingId,
          expected_version: normalizedVersion,
          params,
          previous_rating100: previousRating100,
          active_filter_may_exclude: activeFilterMayExclude
        },
        idempotent_reconcilable: idempotentReconcilable,
        submitted_at_ms: submittedAt,
        native_action: nativeAction
      });
    } finally {
      inFlightLocalCommandIds.delete(commandId);
    }
    if (reply?.deduplicated === true) {
      if (reply.record) {
        const sanitized = sanitizePersistedReceipt(reply.record);
        if (sanitized)
          pendingMirror.set(sanitized.command_id, sanitized);
      }
      syncActionsStore();
      recomputeViewAndInspector();
      return {
        ok: Boolean(reply.ok),
        deduplicated: true,
        command_id: reply.command_id ?? commandId,
        record: reply.record ?? pendingMirror.get(commandId) ?? optimisticRecord,
        ...reply.error ? { error: reply.error } : {}
      };
    }
    if (!reply || reply.status === "unknown_awaiting_reconcile" || reply.result?.type === "unconfirmed") {
      const reason = reply?.reason ?? reply?.result?.code ?? "transport_disconnected";
      const updated = sanitizePersistedReceipt(reply?.record ?? {
        ...optimisticRecord ?? {},
        command_id: commandId,
        category,
        action_key: actionKey,
        target_entity_id: targetEntityId,
        status: { status: "unknown_awaiting_reconcile", reason },
        updated_at_ms: now()
      });
      if (updated) {
        pendingMirror.set(commandId, updated);
      }
      if (reply?.snapshot) {
        await applyFullSnapshot(reply.snapshot, { isHandshake: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: false, uncertain: true, command_id: commandId, reason, record: updated };
    }
    if (reply.status === "succeeded" && reply.receipt) {
      pendingMirror.delete(commandId);
      const settled = settleCommandRecord(commandId, { status: "succeeded", receipt: reply.receipt }, reply.record ?? optimisticRecord);
      if (reply.snapshot) {
        await applyFullSnapshot(reply.snapshot, { isHandshake: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: true, command_id: commandId, record: settled };
    }
    if (reply.status === "failed" && reply.error) {
      pendingMirror.delete(commandId);
      if (TRANSPORT_UNCERTAIN_CODES.has(reply.error.code) && reply.record?.status?.status === "unknown_awaiting_reconcile") {
        const updated = sanitizePersistedReceipt(reply.record);
        if (updated)
          pendingMirror.set(commandId, updated);
        syncActionsStore();
        recomputeViewAndInspector();
        return { ok: false, uncertain: true, command_id: commandId, error: reply.error, record: updated };
      }
      const settled = settleCommandRecord(commandId, { status: "failed", error: reply.error }, reply.record ?? optimisticRecord);
      if (reply.snapshot) {
        await applyFullSnapshot(reply.snapshot, { isHandshake: false });
      } else {
        syncActionsStore();
        recomputeViewAndInspector();
      }
      return { ok: false, command_id: commandId, error: reply.error, record: settled };
    }
    if (reply.result?.type === "job_updated" && reply.result.job) {
      pendingMirror.delete(commandId);
      const settled = settleCommandRecord(commandId, {
        status: "succeeded",
        receipt: { command_id: commandId, detail: reply.result.job }
      }, optimisticRecord);
      syncActionsStore();
      recomputeViewAndInspector();
      return { ok: true, command_id: commandId, record: settled };
    }
    const unknownCode = reply.result?.code ?? "receipt_unconfirmed";
    const updated = sanitizePersistedReceipt({
      ...optimisticRecord ?? {},
      command_id: commandId,
      category,
      action_key: actionKey,
      target_entity_id: targetEntityId,
      status: { status: "unknown_awaiting_reconcile", reason: unknownCode },
      updated_at_ms: now()
    });
    if (updated)
      pendingMirror.set(commandId, updated);
    syncActionsStore();
    recomputeViewAndInspector();
    return { ok: false, uncertain: true, command_id: commandId, reason: unknownCode, record: updated };
  }
  function findWorkContext(workId, preferredRowId = null) {
    if (typeof preferredRowId === "string" && preferredRowId.length > 0) {
      const preferredEntry = rawWorks.find((entry) => entry.row_id === preferredRowId);
      if (preferredEntry) {
        if (preferredEntry.work_id === workId) {
          return {
            entry: preferredEntry,
            rating100: preferredEntry.rating100,
            expectedVersion: preferredEntry.expected_version,
            locked: preferredEntry.locked_fields.includes("rating100")
          };
        }
        const preferredCand = preferredEntry.candidates.find((c) => c.work_id === workId);
        if (preferredCand) {
          return {
            entry: preferredEntry,
            rating100: preferredCand.rating100,
            expectedVersion: preferredCand.expected_version ?? preferredEntry.expected_version,
            locked: preferredEntry.locked_fields.includes("rating100")
          };
        }
      }
    }
    for (const entry of rawWorks) {
      if (entry.work_id === workId) {
        return {
          entry,
          rating100: entry.rating100,
          expectedVersion: entry.expected_version,
          locked: entry.locked_fields.includes("rating100")
        };
      }
      const cand = entry.candidates.find((c) => c.work_id === workId);
      if (cand) {
        return {
          entry,
          rating100: cand.rating100,
          expectedVersion: cand.expected_version ?? entry.expected_version,
          locked: entry.locked_fields.includes("rating100")
        };
      }
    }
    return { entry: null, rating100: null, expectedVersion: null, locked: false };
  }
  async function rateWork(workId, stars, expectedVersion = undefined, options = {}) {
    if (!workId || !Number.isInteger(stars) || stars < 1 || stars > 5) {
      return { ok: false, error: "invalid_rating" };
    }
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const opts = options && typeof options === "object" ? options : {};
    const ctx = findWorkContext(workId, opts.rowId ?? null);
    if (ctx.locked) {
      return { ok: false, error: "locked", reason: "Rating field is locked" };
    }
    const rating100 = stars * 20;
    const version = expectedVersion !== undefined && expectedVersion !== null ? expectedVersion : Object.hasOwn(opts, "expectedVersion") && opts.expectedVersion !== undefined ? opts.expectedVersion : ctx.expectedVersion ?? null;
    const previousRating100 = Object.hasOwn(opts, "previousRating100") && opts.previousRating100 !== undefined ? opts.previousRating100 : ctx.rating100;
    const filterMayExclude = activeRatingFilter === "unrated" || activeRatingFilter === "min_4_stars" && rating100 < 80;
    return dispatchPanelCommand({
      ...opts.commandId ? { commandId: opts.commandId } : {},
      category: "work_write",
      actionKey: "work.rate",
      targetEntityId: workId,
      expectedVersion: version,
      previousRating100,
      params: { kind: "stars", stars, rating100 },
      activeFilterMayExclude: filterMayExclude,
      idempotentReconcilable: true,
      nativeAction: {
        kind: "set_work_rating",
        work_id: workId,
        rating100,
        expected_version: version != null ? normalizeVersionFrontier(version) : null
      }
    });
  }
  async function clearWorkRating(workId, expectedVersion = undefined, options = {}) {
    if (!workId)
      return { ok: false, error: "invalid_work" };
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const opts = options && typeof options === "object" ? options : {};
    const ctx = findWorkContext(workId, opts.rowId ?? null);
    if (ctx.locked) {
      return { ok: false, error: "locked", reason: "Rating field is locked" };
    }
    const version = expectedVersion !== undefined && expectedVersion !== null ? expectedVersion : Object.hasOwn(opts, "expectedVersion") && opts.expectedVersion !== undefined ? opts.expectedVersion : ctx.expectedVersion ?? null;
    const previousRating100 = Object.hasOwn(opts, "previousRating100") && opts.previousRating100 !== undefined ? opts.previousRating100 : ctx.rating100;
    const filterMayExclude = activeRatingFilter === "rated" || activeRatingFilter === "min_4_stars";
    return dispatchPanelCommand({
      ...opts.commandId ? { commandId: opts.commandId } : {},
      category: "work_write",
      actionKey: "work.clearRating",
      targetEntityId: workId,
      expectedVersion: version,
      previousRating100,
      params: { kind: "clear" },
      activeFilterMayExclude: filterMayExclude,
      idempotentReconcilable: true,
      nativeAction: {
        kind: "clear_work_rating",
        work_id: workId,
        expected_version: version != null ? normalizeVersionFrontier(version) : null
      }
    });
  }
  async function undoRating(undoToken, { newCommandId } = {}) {
    if (!undoToken || typeof undoToken.work_id !== "string") {
      return { ok: false, error: "invalid_undo_token" };
    }
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canWriteRating) {
      return { ok: false, error: "capability_disabled", reason: caps.writeDisabledReason };
    }
    const confirmedVersion = normalizeVersionFrontier(undoToken.confirmed_version);
    const restoreRating = undoToken.restore_rating100 === undefined ? null : undoToken.restore_rating100;
    const isClear = restoreRating === null;
    const result = await dispatchPanelCommand({
      commandId: newCommandId ?? createCommandId(),
      category: "work_write",
      actionKey: "work.undoRating",
      targetEntityId: undoToken.work_id,
      expectedVersion: confirmedVersion,
      previousRating100: null,
      params: isClear ? { kind: "clear", original_command_id: undoToken.original_command_id } : { kind: "exact", rating100: restoreRating, original_command_id: undoToken.original_command_id },
      idempotentReconcilable: true,
      nativeAction: isClear ? {
        kind: "clear_work_rating",
        work_id: undoToken.work_id,
        expected_version: confirmedVersion,
        undo_of_command_id: undoToken.original_command_id
      } : {
        kind: "set_work_rating",
        work_id: undoToken.work_id,
        rating100: restoreRating,
        expected_version: confirmedVersion,
        undo_of_command_id: undoToken.original_command_id
      }
    });
    if (result.ok) {
      latestUndo = null;
      syncActionsStore();
    }
    return result;
  }
  function setRatingFilter(nextFilter) {
    if (!VALID_RATING_FILTERS.has(nextFilter))
      return;
    activeRatingFilter = nextFilter;
    viewGeneration += 1;
    recomputeViewAndInspector();
  }
  function openBatchWorks(workIds, _fileIds = [], batch = null) {
    batchFilterWorkIds = [...new Set((workIds ?? []).filter((id) => typeof id === "string" && id.length > 0))];
    batchFilterRunCommandId = batch?.run_command_id ?? "batch";
    activeRatingFilter = "all";
    viewGeneration += 1;
    recomputeViewAndInspector();
    if (typeof onOpenLibraryTab === "function") {
      onOpenLibraryTab(batchFilterWorkIds, batch);
    }
  }
  function clearBatchFilter() {
    batchFilterWorkIds = null;
    batchFilterRunCommandId = null;
    viewGeneration += 1;
    recomputeViewAndInspector();
  }
  async function handleViewIntent(intent) {
    if (!intent || typeof intent !== "object")
      return;
    switch (intent.kind) {
      case "select":
        selectedRowId = intent.row_id ?? null;
        inspectorGeneration += 1;
        recomputeViewAndInspector();
        break;
      case "set_layout":
        if (intent.layout === "list" || intent.layout === "gallery") {
          viewLayout = intent.layout;
          recomputeViewAndInspector();
        }
        break;
      case "enter_search": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canQueryLibrary)
          return;
        searchState = Object.freeze({
          ...searchState,
          is_active: true,
          input_expanded: true,
          restore_context: searchState.restore_context ?? Object.freeze({
            path: Object.freeze([]),
            query_override: null,
            selection: selectedRowId,
            anchor: selectedRowId ? Object.freeze({ row_id: selectedRowId }) : null,
            layout: viewLayout
          })
        });
        recomputeViewAndInspector();
        break;
      }
      case "update_search_text":
        searchState = Object.freeze({
          ...searchState,
          is_active: true,
          query_text: String(intent.text ?? "")
        });
        recomputeViewAndInspector();
        break;
      case "submit_search": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        viewGeneration += 1;
        recomputeViewAndInspector();
        if (!caps.canQueryLibrary) {
          return { ok: false, error: "capability_disabled", reason: caps.libraryDisabledReason };
        }
        const resp = await sendRuntimeMessage({
          type: "panel_view_query",
          query_text: searchState.query_text,
          rating_filter: activeRatingFilter,
          batch_work_ids: batchFilterWorkIds
        });
        if (resp?.ok && resp.snapshot) {
          await applyFullSnapshot(resp.snapshot, { isHandshake: false });
        }
        return resp;
      }
      case "collapse_search_input":
        searchState = Object.freeze({ ...searchState, input_expanded: false });
        recomputeViewAndInspector();
        break;
      case "exit_search": {
        const restore = searchState.restore_context;
        searchState = Object.freeze({
          is_active: false,
          input_expanded: false,
          query_text: "",
          readiness: searchReadiness,
          restore_context: null
        });
        if (restore) {
          selectedRowId = restore.selection ?? selectedRowId;
          viewLayout = restore.layout ?? viewLayout;
        }
        viewGeneration += 1;
        recomputeViewAndInspector();
        break;
      }
      case "apply_refresh":
        await resync({ reconnect: true });
        break;
      default:
        break;
    }
  }
  async function handleInspectorIntent(intent) {
    if (!intent || typeof intent !== "object")
      return;
    switch (intent.kind) {
      case "select":
        selectedRowId = intent.target?.row_id ?? null;
        inspectorGeneration += 1;
        recomputeViewAndInspector();
        break;
      case "clear":
        selectedRowId = null;
        inspectorGeneration += 1;
        recomputeViewAndInspector();
        break;
      case "select_disambiguated_work":
        if (selectedRowId && typeof intent.work_id === "string") {
          chosenWorkByRow.set(selectedRowId, intent.work_id);
          inspectorGeneration += 1;
          recomputeViewAndInspector();
        }
        break;
      case "prepare_write_action": {
        const snap = inspectorStore.getSnapshot();
        const workId = snap.target?.work_id ?? null;
        const version = snap.detail?.expected_version ?? null;
        const writeOpts = {
          ...snap.target?.row_id ? { rowId: snap.target.row_id } : {},
          ...snap.detail && Object.hasOwn(snap.detail, "rating100") && snap.detail.rating100 !== undefined ? { previousRating100: snap.detail.rating100 } : {}
        };
        if (!workId)
          return;
        if (intent.action_key === "work.rate" && intent.params?.stars) {
          await rateWork(workId, intent.params.stars, version, writeOpts);
        } else if (intent.action_key === "work.clearRating") {
          await clearWorkRating(workId, version, writeOpts);
        }
        break;
      }
      case "work_rating_updated":
        applyConfirmedWorkRatingLocally(intent.work_id, intent.new_rating100 ?? null, intent.new_version ?? null);
        break;
      default:
        break;
    }
  }
  async function handleActionIntent(intent) {
    if (!intent || typeof intent !== "object")
      return;
    switch (intent.kind) {
      case "rate_work": {
        const rateOpts = {
          commandId: intent.command_id,
          ...Object.hasOwn(intent, "previous_rating100") && intent.previous_rating100 !== undefined ? { previousRating100: intent.previous_rating100 } : {}
        };
        if (intent.input?.kind === "clear") {
          await clearWorkRating(intent.work_id, intent.expected_version, rateOpts);
        } else if (intent.input?.kind === "stars") {
          await rateWork(intent.work_id, intent.input.stars, intent.expected_version, rateOpts);
        }
        break;
      }
      case "dispatch_undo":
        await undoRating(intent.undo_token, { newCommandId: intent.new_command_id });
        break;
      case "reconcile_pending":
        await resync({ reconnect: true });
        break;
      case "dismiss_settled":
        if (typeof intent.command_id === "string") {
          settledReceipts.delete(intent.command_id);
          await sendRuntimeMessage({ type: "panel_dismiss_receipt", command_id: intent.command_id });
          syncActionsStore();
        }
        break;
      default:
        break;
    }
  }
  function resolveJobFromIntent(current, intent) {
    const runCommandId = typeof intent?.run_command_id === "string" ? intent.run_command_id : "";
    if (!runCommandId) {
      return {
        ok: false,
        error: Object.freeze({
          code: "invalid_argument",
          message: "Missing run_command_id for job intent",
          retryable: false
        })
      };
    }
    const explicitNodeId = typeof intent.node_id === "string" && intent.node_id ? intent.node_id : null;
    const explicitWorkspaceId = typeof intent.workspace_id === "string" && intent.workspace_id ? intent.workspace_id : null;
    const explicitNamespace = typeof intent.namespace === "string" && intent.namespace ? intent.namespace : null;
    if (explicitNodeId) {
      const exact = current.jobs.find((j) => j.run_command_id === runCommandId && j.node_id === explicitNodeId && (!explicitWorkspaceId || j.workspace_id === explicitWorkspaceId) && (!explicitNamespace || j.namespace === explicitNamespace)) ?? current.jobs.find((j) => j.run_command_id === runCommandId && j.node_id === explicitNodeId);
      if (exact) {
        return {
          ok: true,
          matchedRow: exact,
          job: {
            node_id: exact.node_id,
            workspace_id: explicitWorkspaceId ?? exact.workspace_id,
            namespace: explicitNamespace ?? exact.namespace,
            run_command_id: exact.run_command_id
          }
        };
      }
      return {
        ok: true,
        matchedRow: null,
        job: {
          node_id: explicitNodeId,
          workspace_id: explicitWorkspaceId ?? current.workspace_id,
          namespace: explicitNamespace ?? "import",
          run_command_id: runCommandId
        }
      };
    }
    const matches = current.jobs.filter((j) => j.run_command_id === runCommandId);
    const matchingNodes = new Set(matches.map((j) => j.node_id));
    if (matchingNodes.size > 1) {
      return {
        ok: false,
        error: Object.freeze({
          code: "ambiguous_job_target",
          message: `Ambiguous job target for ${runCommandId}: reported by multiple nodes (${[...matchingNodes].join(", ")}); specify node_id explicitly`,
          retryable: false
        })
      };
    }
    if (matches.length === 1) {
      const only = matches[0];
      return {
        ok: true,
        matchedRow: only,
        job: {
          node_id: only.node_id,
          workspace_id: explicitWorkspaceId ?? only.workspace_id,
          namespace: explicitNamespace ?? only.namespace,
          run_command_id: only.run_command_id
        }
      };
    }
    return {
      ok: false,
      error: Object.freeze({
        code: "not_found",
        message: `Job ${runCommandId} not found in current activity snapshot`,
        retryable: false
      })
    };
  }
  async function executeJobControlAction(jobAction, targetSpec) {
    const current = activityStore.getSnapshot();
    const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
    if (!caps.canControlJobs) {
      return { ok: false, error: "capability_disabled", reason: caps.controlDisabledReason };
    }
    const resolved = resolveJobFromIntent(current, targetSpec);
    if (!resolved.ok) {
      activityStore.setSnapshot(Object.freeze({ ...current, last_error: resolved.error }));
      return { ok: false, error: resolved.error };
    }
    const targetJob = resolved.job;
    if (resolved.matchedRow) {
      if (jobAction === "pause" && !resolved.matchedRow.supports_pause) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Pause is not supported for this job"
        };
      }
      if (jobAction === "resume" && !resolved.matchedRow.supports_resume) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Resume is not supported for this job"
        };
      }
      if (jobAction === "cancel" && !resolved.matchedRow.supports_cancel) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Cancel is not supported for this job"
        };
      }
      if (jobAction === "retry" && !resolved.matchedRow.supports_retry) {
        return {
          ok: false,
          error: "capability_disabled",
          reason: "Retry is not supported for this job"
        };
      }
    }
    return dispatchPanelCommand({
      ...typeof targetSpec?.command_id === "string" && targetSpec.command_id ? { commandId: targetSpec.command_id } : {},
      category: "task_control",
      actionKey: `job.${jobAction}`,
      targetEntityId: targetJob.run_command_id,
      targetKey: formatJobTargetKey(targetJob.node_id, targetJob.run_command_id),
      nodeId: targetJob.node_id,
      workspaceId: targetJob.workspace_id,
      namespace: targetJob.namespace,
      runCommandId: targetJob.run_command_id,
      params: {
        job_action: jobAction,
        job_identity: targetJob
      },
      idempotentReconcilable: true,
      nativeAction: {
        kind: "job_action",
        node_id: targetJob.node_id,
        command_id: targetJob.run_command_id,
        job_action: jobAction
      }
    });
  }
  async function controlJob(jobAction, jobIdentity, { commandId } = {}) {
    if (!["pause", "resume", "cancel", "retry"].includes(jobAction)) {
      return { ok: false, error: { code: "invalid_argument", message: `Unsupported job action "${jobAction}"`, retryable: false } };
    }
    return executeJobControlAction(jobAction, {
      ...typeof jobIdentity === "string" ? { run_command_id: jobIdentity } : jobIdentity ?? {},
      ...commandId ? { command_id: commandId } : {}
    });
  }
  async function handleActivityIntent(intent) {
    if (!intent || typeof intent !== "object")
      return { ok: false, error: "invalid_intent" };
    const current = activityStore.getSnapshot();
    switch (intent.kind) {
      case "load_jobs":
        return resync({ reconnect: true });
      case "set_job_expanded": {
        const hasNode = typeof intent.node_id === "string" && intent.node_id.length > 0;
        const hasWorkspace = typeof intent.workspace_id === "string" && intent.workspace_id.length > 0;
        const hasNamespace = typeof intent.namespace === "string" && intent.namespace.length > 0;
        const nextJobs = current.jobs.map((job) => {
          const idMatches = job.run_command_id === intent.run_command_id && (!hasNode || job.node_id === intent.node_id) && (!hasWorkspace || job.workspace_id === intent.workspace_id) && (!hasNamespace || job.namespace === intent.namespace);
          return idMatches ? copyJobMeta(job, Object.freeze({ ...job, expanded: Boolean(intent.expanded) })) : job;
        });
        activityStore.setSnapshot(Object.freeze({ ...current, jobs: Object.freeze(nextJobs) }));
        return { ok: true };
      }
      case "load_more_targets": {
        const resolved = resolveJobFromIntent(current, intent);
        if (!resolved.ok) {
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: resolved.error }));
          return { ok: false, error: resolved.error };
        }
        if (!resolved.matchedRow) {
          const error = Object.freeze({
            code: "not_found",
            message: `Job ${resolved.job.run_command_id} not found on node ${resolved.job.node_id}`,
            retryable: false
          });
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: error }));
          return { ok: false, error };
        }
        const row = resolved.matchedRow;
        const targetJob = resolved.job;
        if (!row.has_more_targets) {
          return {
            ok: true,
            node_id: targetJob.node_id,
            run_command_id: targetJob.run_command_id,
            targets: [],
            has_more_targets: false,
            next_target_cursor: null,
            total_loaded: Object.keys(row.targets ?? {}).length
          };
        }
        const rawCursor = intent.cursor !== undefined ? intent.cursor : row.next_target_cursor;
        const cursor = rawCursor === null || rawCursor === undefined || rawCursor === "" ? null : rawCursor;
        if (cursor !== null && !isValidTargetKeyCursor(cursor)) {
          const error = Object.freeze({
            code: "invalid_argument",
            message: "Invalid next_target_cursor: expected 64-char lowercase hex target key",
            retryable: false
          });
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: error }));
          return { ok: false, error };
        }
        let limit = null;
        if (intent.limit !== undefined && intent.limit !== null) {
          if (!Number.isSafeInteger(intent.limit) || intent.limit < 1 || intent.limit > MAX_BRIDGE_JOB_TARGETS) {
            const error = Object.freeze({
              code: "invalid_argument",
              message: `Invalid target page limit: expected integer 1..=${MAX_BRIDGE_JOB_TARGETS}`,
              retryable: false
            });
            activityStore.setSnapshot(Object.freeze({ ...current, last_error: error }));
            return { ok: false, error };
          }
          limit = intent.limit;
        }
        if (connectionStore.getSnapshot().phase !== "connected") {
          const error = Object.freeze({
            code: "unavailable",
            message: "Disconnected from Trove native host",
            retryable: true
          });
          return { ok: false, error };
        }
        const dedupKey = `${targetJob.node_id}\x00${targetJob.run_command_id}\x00${cursor ?? ""}`;
        const existingInFlight = inFlightTargetPageLoads.get(dedupKey);
        if (existingInFlight) {
          return existingInFlight.then((res) => ({ ...res, deduplicated: true }));
        }
        const startEpoch = targetPaginationEpoch;
        const startAttempt = row.progress.watermark.attempt;
        const startTargetsKnown = row.progress.targets_known;
        const identityKey = formatJobIdentityKey(targetJob);
        const fetchPromise = (async () => {
          const reply = await sendRuntimeMessage({
            type: "bridge_rpc",
            action: {
              kind: "load_job_targets",
              node_id: targetJob.node_id,
              command_id: targetJob.run_command_id,
              ...cursor !== null ? { cursor } : {},
              ...limit !== null ? { limit } : {}
            }
          });
          if (destroyed || targetPaginationEpoch !== startEpoch) {
            return {
              ok: false,
              stale: true,
              error: Object.freeze({
                code: "cancelled",
                message: "Target page invalidated by disconnect or reconnect",
                retryable: true
              })
            };
          }
          const result = reply?.result;
          if (!result || typeof result !== "object") {
            const error = Object.freeze({
              code: "unavailable",
              message: "Failed to load job targets from native host",
              retryable: true
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }
          if (result.type === "error") {
            const code = typeof result.code === "string" ? result.code : "unavailable";
            const error = Object.freeze({
              code,
              message: typeof result.message === "string" && result.message ? result.message : `Failed to load job targets (${code})`,
              retryable: TRANSPORT_UNCERTAIN_CODES.has(code)
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }
          if (result.type !== "job_targets_page" || result.node_id !== targetJob.node_id || result.command_id !== targetJob.run_command_id || !Array.isArray(result.targets) || result.targets.length > MAX_BRIDGE_JOB_TARGETS || typeof result.has_more_targets !== "boolean") {
            const error = Object.freeze({
              code: "invalid_response",
              message: "Invalid job_targets_page response from native host",
              retryable: false
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }
          let prevKey = cursor;
          for (const item of result.targets) {
            if (!item || typeof item !== "object" || !isValidTargetKeyCursor(item.target_key)) {
              const error = Object.freeze({
                code: "invalid_response",
                message: "Invalid target_key in job_targets_page response",
                retryable: false
              });
              activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
              return { ok: false, error };
            }
            if (prevKey !== null && item.target_key <= prevKey) {
              const error = Object.freeze({
                code: "invalid_response",
                message: "Out-of-order or duplicate target_key in job_targets_page response",
                retryable: false
              });
              activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
              return { ok: false, error };
            }
            prevKey = item.target_key;
          }
          const pageNextCursor = result.next_target_cursor ?? null;
          if (result.has_more_targets) {
            if (result.targets.length === 0 || !isValidTargetKeyCursor(pageNextCursor) || pageNextCursor !== result.targets[result.targets.length - 1].target_key) {
              const error = Object.freeze({
                code: "invalid_response",
                message: "Missing or inconsistent next_target_cursor in job_targets_page response",
                retryable: false
              });
              activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
              return { ok: false, error };
            }
          } else if (pageNextCursor !== null) {
            const error = Object.freeze({
              code: "invalid_response",
              message: "Unexpected next_target_cursor on final job_targets_page response",
              retryable: false
            });
            activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), last_error: error }));
            return { ok: false, error };
          }
          const latestSnapshot = activityStore.getSnapshot();
          const jobIdx = latestSnapshot.jobs.findIndex((j) => formatJobIdentityKey(j) === identityKey);
          if (jobIdx < 0) {
            return {
              ok: false,
              stale: true,
              error: Object.freeze({
                code: "not_found",
                message: `Job ${targetJob.run_command_id} no longer present`,
                retryable: false
              })
            };
          }
          const latestJob = latestSnapshot.jobs[jobIdx];
          if (latestJob.progress.watermark.attempt !== startAttempt) {
            return {
              ok: false,
              stale: true,
              error: Object.freeze({
                code: "stale_attempt",
                message: "Job attempt advanced while loading targets",
                retryable: true
              })
            };
          }
          const latestPagination = JOB_PAGINATION_STATES.get(latestJob) ?? null;
          const growthResetDuringFetch = latestJob.progress.targets_known > startTargetsKnown || latestPagination !== null && latestPagination.cursor !== cursor;
          const { updatedJob, projectedPage } = mergeJobTargetsPage(latestJob, result.targets, {
            hasMoreTargets: growthResetDuringFetch ? true : result.has_more_targets,
            nextTargetCursor: growthResetDuringFetch ? null : pageNextCursor
          });
          const nextJobs = latestSnapshot.jobs.slice();
          nextJobs[jobIdx] = updatedJob;
          activityStore.setSnapshot(Object.freeze({
            ...latestSnapshot,
            jobs: Object.freeze(nextJobs),
            last_error: null
          }));
          return {
            ok: true,
            node_id: targetJob.node_id,
            run_command_id: targetJob.run_command_id,
            targets: projectedPage,
            has_more_targets: updatedJob.has_more_targets,
            next_target_cursor: updatedJob.next_target_cursor,
            total_loaded: Object.keys(updatedJob.targets).length
          };
        })();
        inFlightTargetPageLoads.set(dedupKey, fetchPromise);
        fetchPromise.finally(() => {
          if (inFlightTargetPageLoads.get(dedupKey) === fetchPromise) {
            inFlightTargetPageLoads.delete(dedupKey);
          }
        });
        return fetchPromise;
      }
      case "pause_job":
        return executeJobControlAction("pause", intent);
      case "resume_job":
        return executeJobControlAction("resume", intent);
      case "cancel_job":
        return executeJobControlAction("cancel", intent);
      case "open_view_this_batch": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canViewJobResults) {
          return { ok: false, error: "capability_disabled", reason: caps.jobResultsDisabledReason };
        }
        const resolved = resolveJobFromIntent(current, intent);
        if (!resolved.ok) {
          activityStore.setSnapshot(Object.freeze({ ...current, last_error: resolved.error }));
          return { ok: false, error: resolved.error };
        }
        const targetJob = resolved.job;
        const rawJob = (lastRawPayload?.state?.jobs ?? []).find((j) => (j.run_command_id ?? j.command_id) === targetJob.run_command_id && (!j.node_id || j.node_id === targetJob.node_id));
        const inlineBatch = rawJob?.batch_summary ?? rawJob?.view_this_batch ?? null;
        if (inlineBatch) {
          const projected = projectBatchSummaryToViewThisBatch(inlineBatch, targetJob.run_command_id);
          activityStore.setSnapshot(Object.freeze({ ...current, view_this_batch: projected }));
          return { ok: true, batch: projected };
        }
        const reply = await sendRuntimeMessage({
          type: "bridge_rpc",
          action: {
            kind: "get_job_results",
            node_id: targetJob.node_id,
            command_id: targetJob.run_command_id
          }
        });
        if (reply?.result?.batch_summary || reply?.result?.view_this_batch) {
          const projected = projectBatchSummaryToViewThisBatch(reply.result.batch_summary ?? reply.result.view_this_batch, targetJob.run_command_id);
          activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), view_this_batch: projected }));
          return { ok: true, batch: projected };
        }
        return { ok: false, error: reply?.result ?? { code: "unavailable", message: "Batch results unavailable" } };
      }
      case "recheck_batch_local_visibility": {
        const caps = describeHostCapabilities(connectionStore.getSnapshot(), { readOnly: libraryReadOnly });
        if (!caps.canViewJobResults) {
          return { ok: false, error: "capability_disabled", reason: caps.jobResultsDisabledReason };
        }
        const batch = current.view_this_batch;
        if (!batch)
          return { ok: false, error: "no_batch" };
        const reply = await sendRuntimeMessage({
          type: "bridge_rpc",
          action: {
            kind: "recheck_batch_visibility",
            run_command_id: batch.run_command_id
          }
        });
        if (reply?.result?.batch_summary || reply?.result?.view_this_batch) {
          const projected = projectBatchSummaryToViewThisBatch(reply.result.batch_summary ?? reply.result.view_this_batch, batch.run_command_id);
          activityStore.setSnapshot(Object.freeze({ ...activityStore.getSnapshot(), view_this_batch: projected }));
          return { ok: true, batch: projected };
        }
        await resync({ reconnect: true });
        return { ok: true };
      }
      case "close_view_this_batch":
        activityStore.setSnapshot(Object.freeze({ ...current, view_this_batch: null }));
        return { ok: true };
      default:
        return { ok: false, error: "unknown_intent" };
    }
  }
  const onRuntimeMessage = (message) => {
    if (destroyed || !message || typeof message !== "object")
      return;
    if (message.type === "panel_disconnect") {
      markDisconnected(message.reason ?? "native_port_disconnected", message);
      return;
    }
    if (message.type === "panel_handshake") {
      applyFullSnapshot(message, { isHandshake: true });
      return;
    }
    if (message.type === "panel_snapshot" || message.type === "panel_full_snapshot") {
      applyFullSnapshot(message, { isHandshake: false });
      return;
    }
    if (message.type === "bridge_state_push") {
      if (!message.connected || message.state?.host_connected === false) {
        markDisconnected("bridge_disconnected", message);
      } else {
        applyFullSnapshot({
          ok: true,
          worker_incarnation_id: message.worker_incarnation_id,
          route_generation: message.route_generation,
          revision: message.revision,
          connected: Boolean(message.connected),
          connecting: Boolean(message.connecting),
          stale: Boolean(message.stale),
          native_capabilities: message.native_capabilities,
          state: message.state,
          capture_batches: message.capture_batches ?? [],
          relay_imports: message.relay_imports ?? [],
          unconfirmed: message.unconfirmed ?? [],
          pending_receipts: message.pending_receipts,
          settled_receipts: message.settled_receipts
        }, { isHandshake: false });
      }
    }
  };
  function connectSyncPort() {
    if (destroyed || typeof api?.runtime?.connect !== "function")
      return;
    clearReconnectTimer();
    try {
      const port = api.runtime.connect({ name: PANEL_SYNC_PORT_NAME });
      panelPort = port;
      port.onMessage?.addListener?.((frame) => {
        if (destroyed || port !== panelPort)
          return;
        if (frame?.type === "panel_disconnect") {
          markDisconnected(frame.reason ?? "native_port_disconnected", frame);
        } else if (frame?.type === "panel_handshake") {
          applyFullSnapshot(frame, { isHandshake: true });
        } else if (frame?.type === "panel_snapshot" || frame?.type === "panel_full_snapshot") {
          applyFullSnapshot(frame, { isHandshake: false });
        }
      });
      port.onDisconnect?.addListener?.(() => {
        if (port !== panelPort)
          return;
        panelPort = null;
        if (!destroyed) {
          markDisconnected("service_worker_disconnected");
          schedulePortReconnect();
        }
      });
    } catch {
      panelPort = null;
      schedulePortReconnect();
    }
  }
  api?.runtime?.onMessage?.addListener?.(onRuntimeMessage);
  connectSyncPort();
  function destroy() {
    if (destroyed)
      return;
    destroyed = true;
    clearReconnectTimer();
    api?.runtime?.onMessage?.removeListener?.(onRuntimeMessage);
    if (panelPort) {
      const port = panelPort;
      panelPort = null;
      try {
        port.disconnect?.();
      } catch {}
    }
  }
  return {
    stores: Object.freeze({
      connection: connectionStore,
      activity: activityStore,
      view: viewStore,
      inspector: inspectorStore,
      actions: actionsStore,
      meta: metaStore
    }),
    journal,
    getSyncState: () => Object.freeze({
      worker_incarnation_id: currentIncarnationId,
      route_generation: latestRouteGeneration,
      revision: lastAppliedRevision,
      port_connected: Boolean(panelPort),
      reconnect_attempts: reconnectAttempt
    }),
    resync,
    reloadConflict,
    reconnectPort: connectSyncPort,
    markDisconnected,
    applyFullSnapshot,
    dispatchPanelCommand,
    controlJob,
    rateWork,
    clearWorkRating,
    undoRating,
    setRatingFilter,
    openBatchWorks,
    clearBatchFilter,
    handleViewIntent,
    handleInspectorIntent,
    handleActionIntent,
    handleActivityIntent,
    destroy
  };
}

// browser-helper/extension/panel-app.tsx
var jsx_runtime14 = __toESM(require_jsx_runtime(), 1);
var FILTER_OPTIONS2 = [
  { id: "all", label: "All" },
  { id: "unrated", label: "Unrated" },
  { id: "rated", label: "Rated" },
  { id: "min_4_stars", label: "4★+" }
];
function latestSyncStatus2(connection) {
  if (!connection)
    return;
  const commits = Object.values(connection.sync_commits ?? {});
  if (commits.length > 0) {
    commits.sort((a, b) => b.updated_at_ms - a.updated_at_ms);
    const newest = commits[0];
    if (newest) {
      return syncCommitStateToStatus(newest.state.state);
    }
  }
  return connectionPhaseToStatus(connection.phase);
}
function jobIdentityPayload(job) {
  return {
    node_id: job.node_id,
    workspace_id: job.workspace_id,
    namespace: job.namespace,
    run_command_id: job.run_command_id
  };
}
function isActiveJobRow(job) {
  const s = job.progress.state;
  return s === "running" || s === "pending" || s === "draining" || s === "paused";
}
function matchesExtensionActivityFilter(job, filter) {
  if (filter === "all")
    return true;
  if (filter === "active")
    return isActiveJobRow(job);
  if (filter === "failed")
    return job.progress.state === "failed";
  return job.origin === filter;
}
function ExtensionJobsActivityPanel({
  bridge,
  compact = true,
  onOpenBatchWorks
}) {
  const snapshot = useSnapshotStore(bridge.stores.activity);
  const connection = useSnapshotStore(bridge.stores.connection);
  const meta = useSnapshotStore(bridge.stores.meta);
  const [filter, setFilter] = import_react17.useState("all");
  const canQueryLibrary = meta.capabilities.canQueryLibrary;
  const libraryDisabledReason = meta.capabilities.libraryDisabledReason;
  const hasLibrarySurface = meta.isSidePanel || Boolean(onOpenBatchWorks);
  const canOpenBatchWorks = canQueryLibrary && hasLibrarySurface;
  const openBatchDisabledReason = !canQueryLibrary ? libraryDisabledReason : !hasLibrarySurface ? "Open in Side Panel to browse batch works in library" : null;
  const canControlJobs = meta.capabilities.canControlJobs;
  const controlDisabledReason = meta.capabilities.controlDisabledReason;
  const canViewJobResults = meta.capabilities.canViewJobResults;
  const jobResultsDisabledReason = meta.capabilities.jobResultsDisabledReason;
  const hasStaleObservation = snapshot.jobs.some((job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected");
  const connectionDisconnected = connection !== null && connection !== undefined && connection.phase !== "connected" && connection.phase !== "connecting";
  const filterCounts = {
    all: snapshot.jobs.length,
    active: snapshot.jobs.filter(isActiveJobRow).length,
    capture: snapshot.jobs.filter((job) => job.origin === "capture").length,
    subscription: snapshot.jobs.filter((job) => job.origin === "subscription").length,
    failed: snapshot.jobs.filter((job) => job.progress.state === "failed").length
  };
  const visibleJobs = snapshot.jobs.filter((job) => matchesExtensionActivityFilter(job, filter));
  const filterOptions = [
    { id: "all", label: "All" },
    { id: "active", label: "Active" },
    { id: "capture", label: "Captures" },
    { id: "subscription", label: "Subscriptions" },
    { id: "failed", label: "Failed" }
  ];
  return /* @__PURE__ */ jsx_runtime14.jsxs("section", {
    className: "trove-panel",
    "aria-label": "Import jobs and activity",
    "data-testid": "jobs-activity-panel",
    children: [
      /* @__PURE__ */ jsx_runtime14.jsxs("header", {
        className: "trove-panel-toolbar",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsxs("div", {
            className: "trove-toolbar-group",
            children: [
              /* @__PURE__ */ jsx_runtime14.jsx("h2", {
                className: "trove-panel-title",
                children: "Activity"
              }),
              /* @__PURE__ */ jsx_runtime14.jsxs("span", {
                className: "trove-badge",
                "data-tone": snapshot.badge.has_error ? "error" : "accent",
                children: [
                  snapshot.badge.active_count,
                  " active"
                ]
              }),
              connection && /* @__PURE__ */ jsx_runtime14.jsx(StatusBadge, {
                status: connectionPhaseToStatus(connection.phase)
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime14.jsx("button", {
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
          })
        ]
      }),
      (hasStaleObservation || connectionDisconnected) && /* @__PURE__ */ jsx_runtime14.jsx("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "activity-disconnect-banner",
        children: /* @__PURE__ */ jsx_runtime14.jsx("span", {
          children: "Live job observation is disconnected or stale — ETA countdowns are paused until fresh samples arrive."
        })
      }),
      snapshot.last_error && /* @__PURE__ */ jsx_runtime14.jsxs("div", {
        className: "trove-banner",
        "data-tone": "error",
        role: "alert",
        "data-testid": "activity-error-banner",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsx("span", {
            children: snapshot.last_error.message
          }),
          snapshot.last_error.error_id && /* @__PURE__ */ jsx_runtime14.jsx("span", {
            className: "trove-error-id",
            children: snapshot.last_error.error_id
          })
        ]
      }),
      snapshot.view_this_batch && /* @__PURE__ */ jsx_runtime14.jsx(BatchSummaryCard, {
        batch: snapshot.view_this_batch,
        canRecheck: canViewJobResults,
        recheckDisabledReason: jobResultsDisabledReason ?? "Batch results via Native Messaging requires a host version supporting job_results",
        canOpenBatchWorks,
        openBatchDisabledReason,
        onRecheck: () => {
          bridge.handleActivityIntent({ kind: "recheck_batch_local_visibility" });
        },
        onClose: () => {
          bridge.handleActivityIntent({ kind: "close_view_this_batch" });
        },
        onOpenBatchWorks: (workIds, fileIds, batch) => {
          if (!canOpenBatchWorks)
            return;
          bridge.openBatchWorks(workIds, fileIds, batch);
          onOpenBatchWorks?.(workIds, fileIds, batch);
        }
      }),
      snapshot.jobs.length > 0 && /* @__PURE__ */ jsx_runtime14.jsx("div", {
        className: "trove-toolbar-group",
        role: "toolbar",
        "aria-label": "Filter extension jobs",
        "data-testid": "ext-activity-filter-bar",
        children: filterOptions.map((option) => {
          const selected = filter === option.id;
          const count = filterCounts[option.id];
          return /* @__PURE__ */ jsx_runtime14.jsxs("button", {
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
      snapshot.jobs.length === 0 ? /* @__PURE__ */ jsx_runtime14.jsx(EmptyState, {
        kind: "empty",
        title: "No jobs yet",
        description: "Import jobs and subscription runs for this workspace appear here."
      }) : visibleJobs.length === 0 ? /* @__PURE__ */ jsx_runtime14.jsxs("div", {
        className: "trove-empty-state",
        "data-testid": "ext-activity-filter-empty",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsx("p", {
            children: "No jobs match this filter."
          }),
          /* @__PURE__ */ jsx_runtime14.jsx("button", {
            type: "button",
            className: "trove-btn",
            "data-testid": "ext-activity-filter-reset",
            onClick: () => setFilter("all"),
            children: "Show all jobs"
          })
        ]
      }) : /* @__PURE__ */ jsx_runtime14.jsx("div", {
        style: { display: "flex", flexDirection: "column", gap: "8px" },
        children: visibleJobs.map((job) => {
          const identity = jobIdentityPayload(job);
          const rowKey = formatJobIdentityKey(identity);
          const supportsPause = job.supports_pause && (job.can_pause ?? true);
          const supportsResume = job.supports_resume && (job.can_resume ?? true);
          const supportsCancel = job.supports_cancel && (job.can_cancel ?? true);
          const supportsRetry = job.supports_retry && (job.can_retry ?? true);
          const baseSnap = jobRowToProgressSnapshot(job, canControlJobs, controlDisabledReason, supportsRetry);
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
          return /* @__PURE__ */ jsx_runtime14.jsx("div", {
            "data-testid": "ext-job-item",
            "data-node-id": job.node_id,
            "data-workspace-id": job.workspace_id,
            "data-namespace": job.namespace,
            "data-run-command-id": job.run_command_id,
            children: /* @__PURE__ */ jsx_runtime14.jsx(ProgressRow, {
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
              ...supportsPause ? {
                onPause: () => {
                  bridge.handleActivityIntent({
                    kind: "pause_job",
                    ...identity
                  });
                }
              } : {},
              ...supportsResume ? {
                onResume: () => {
                  bridge.handleActivityIntent({
                    kind: "resume_job",
                    ...identity
                  });
                }
              } : {},
              ...supportsCancel ? {
                onCancel: () => {
                  bridge.handleActivityIntent({
                    kind: "cancel_job",
                    ...identity
                  });
                }
              } : {},
              ...supportsRetry ? {
                onRetry: () => {
                  bridge.controlJob("retry", identity);
                }
              } : {},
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
      snapshot.has_more && /* @__PURE__ */ jsx_runtime14.jsx("button", {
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
  const activity = useSnapshotStore(bridge.stores.activity);
  const hasStale = activity.jobs.some((job) => job.progress.observation_stale || job.progress.waiting_reason === "disconnected");
  return /* @__PURE__ */ jsx_runtime14.jsxs("span", {
    className: "trove-ext-conn-strip",
    "data-testid": "ext-connection-status",
    children: [
      /* @__PURE__ */ jsx_runtime14.jsx(StatusBadge, {
        status: connectionPhaseToStatus(connection.phase)
      }),
      hasStale && /* @__PURE__ */ jsx_runtime14.jsx("span", {
        className: "trove-badge",
        "data-tone": "warning",
        "data-testid": "ext-stale-indicator",
        role: "status",
        children: "Stale"
      })
    ]
  });
}
function PopupSharedJobsPanel({
  bridge,
  compact = true,
  onOpenBatchWorks
}) {
  const connection = useSnapshotStore(bridge.stores.connection);
  const activity = useSnapshotStore(bridge.stores.activity);
  const needsResync = connection.phase !== "connected" || activity.jobs.some((j) => j.progress.observation_stale) || connection.reconciling_commands.length > 0;
  return /* @__PURE__ */ jsx_runtime14.jsxs("div", {
    className: "trove-ext-shared-jobs",
    "data-density": "compact",
    "data-testid": "ext-popup-jobs-root",
    children: [
      needsResync && /* @__PURE__ */ jsx_runtime14.jsxs("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "ext-resync-banner",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsx("span", {
            children: connection.reconciling_commands.length > 0 ? `${connection.reconciling_commands.length} command(s) awaiting receipt reconciliation.` : "Native connection interrupted — live ETAs paused until full snapshot resync."
          }),
          /* @__PURE__ */ jsx_runtime14.jsx("button", {
            type: "button",
            className: "trove-btn",
            "data-testid": "ext-resync-button",
            onClick: () => {
              bridge.resync({ reconnect: true });
            },
            children: "Resync"
          })
        ]
      }),
      /* @__PURE__ */ jsx_runtime14.jsx(ExtensionJobsActivityPanel, {
        bridge,
        compact,
        ...onOpenBatchWorks ? { onOpenBatchWorks } : {}
      })
    ]
  });
}
function SidePanelWorkspace({ bridge }) {
  const meta = useSnapshotStore(bridge.stores.meta);
  const connection = useSnapshotStore(bridge.stores.connection);
  const activity = useSnapshotStore(bridge.stores.activity);
  const actions = useSnapshotStore(bridge.stores.actions);
  const [showActivity, setShowActivity] = import_react17.useState(true);
  const syncStatus = latestSyncStatus2(connection);
  const canQueryLibrary = meta.capabilities.canQueryLibrary;
  const libraryDisabledReason = meta.capabilities.libraryDisabledReason;
  const canWriteRating = meta.capabilities.canWriteRating;
  const writeDisabledReason = meta.capabilities.writeDisabledReason;
  return /* @__PURE__ */ jsx_runtime14.jsxs("div", {
    className: "trove-ext-sidepanel-workspace",
    "data-density": "compact",
    "data-testid": "ext-sidepanel-workspace-root",
    children: [
      meta.batchFilterRunCommandId && /* @__PURE__ */ jsx_runtime14.jsxs("div", {
        className: "trove-banner",
        "data-tone": "accent",
        role: "status",
        "data-testid": "ext-batch-filter-banner",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsxs("span", {
            children: [
              "Showing batch ",
              meta.batchFilterRunCommandId,
              " (",
              meta.batchFilterWorkIds?.length ?? 0,
              " distinct Work(s))"
            ]
          }),
          /* @__PURE__ */ jsx_runtime14.jsx("button", {
            type: "button",
            className: "trove-btn",
            "data-testid": "ext-batch-filter-clear",
            onClick: () => bridge.clearBatchFilter(),
            children: "Show all"
          })
        ]
      }),
      connection.phase !== "connected" && /* @__PURE__ */ jsx_runtime14.jsxs("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "ext-sidepanel-reconnect-banner",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsx("span", {
            children: writeDisabledReason ?? "Disconnected from Trove native host."
          }),
          /* @__PURE__ */ jsx_runtime14.jsx("button", {
            type: "button",
            className: "trove-btn",
            "data-testid": "ext-sidepanel-resync-button",
            onClick: () => {
              bridge.resync({ reconnect: true });
            },
            children: "Reconnect & Resync"
          })
        ]
      }),
      connection.phase === "connected" && !canQueryLibrary && libraryDisabledReason && /* @__PURE__ */ jsx_runtime14.jsx("div", {
        className: "trove-banner",
        "data-tone": "warning",
        role: "status",
        "data-testid": "ext-library-capability-banner",
        children: /* @__PURE__ */ jsx_runtime14.jsx("span", {
          children: libraryDisabledReason
        })
      }),
      /* @__PURE__ */ jsx_runtime14.jsxs("div", {
        className: "trove-panel",
        "data-testid": "rating-workspace-panel",
        "data-compact": "true",
        children: [
          /* @__PURE__ */ jsx_runtime14.jsxs("header", {
            className: "trove-panel-toolbar",
            children: [
              /* @__PURE__ */ jsx_runtime14.jsx("div", {
                className: "trove-toolbar-group",
                role: "tablist",
                "aria-label": "Rating filter",
                children: FILTER_OPTIONS2.map((opt) => /* @__PURE__ */ jsx_runtime14.jsx("button", {
                  type: "button",
                  role: "tab",
                  "aria-selected": meta.activeRatingFilter === opt.id,
                  disabled: !canQueryLibrary,
                  "data-disabled-reason": !canQueryLibrary ? libraryDisabledReason ?? undefined : undefined,
                  title: !canQueryLibrary ? libraryDisabledReason ?? undefined : undefined,
                  className: meta.activeRatingFilter === opt.id ? "trove-btn trove-btn-primary" : "trove-btn",
                  "data-rating-filter": opt.id,
                  onClick: () => bridge.setRatingFilter(opt.id),
                  children: opt.label
                }, opt.id))
              }),
              /* @__PURE__ */ jsx_runtime14.jsxs("div", {
                className: "trove-toolbar-group",
                children: [
                  connection && /* @__PURE__ */ jsx_runtime14.jsx(StatusBadge, {
                    status: connectionPhaseToStatus(connection.phase)
                  }),
                  !canWriteRating && writeDisabledReason && /* @__PURE__ */ jsx_runtime14.jsx("span", {
                    className: "trove-disabled-reason",
                    "data-testid": "workspace-readonly-reason",
                    children: writeDisabledReason
                  }),
                  /* @__PURE__ */ jsx_runtime14.jsxs("button", {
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
              })
            ]
          }),
          /* @__PURE__ */ jsx_runtime14.jsx(ActionBarPanel, {
            store: bridge.stores.actions,
            onIntent: (intent) => {
              bridge.handleActionIntent(intent);
            },
            onReloadConflict: (record) => {
              bridge.reloadConflict(record.target_entity_id, record.command_id);
            },
            ...syncStatus ? { syncStatus } : {}
          }),
          /* @__PURE__ */ jsx_runtime14.jsxs("div", {
            className: "trove-rating-workspace",
            "data-compact": "true",
            children: [
              /* @__PURE__ */ jsx_runtime14.jsx(ViewBrowserPanel, {
                store: bridge.stores.view,
                onIntent: (intent) => {
                  bridge.handleViewIntent(intent);
                },
                canRate: canWriteRating,
                rateDisabledReason: writeDisabledReason,
                onRateRow: (row, stars) => {
                  if (!row.work_id)
                    return;
                  bridge.rateWork(row.work_id, stars, row.work_version ?? null, {
                    rowId: row.row_id,
                    ...row.current_rating100 !== undefined ? { previousRating100: row.current_rating100 } : {}
                  });
                },
                onClearRowRating: (row) => {
                  if (!row.work_id)
                    return;
                  bridge.clearWorkRating(row.work_id, row.work_version ?? null, {
                    rowId: row.row_id,
                    ...row.current_rating100 !== undefined ? { previousRating100: row.current_rating100 } : {}
                  });
                },
                onRunRowAction: (row, action, payload) => {
                  if (!row.work_id)
                    return;
                  const input = payload;
                  const rowOpts = {
                    rowId: row.row_id,
                    ...row.current_rating100 !== undefined ? { previousRating100: row.current_rating100 } : {}
                  };
                  if (action.key === "work.rate" && input?.kind === "stars" && typeof input.stars === "number" && input.stars >= 1 && input.stars <= 5) {
                    bridge.rateWork(row.work_id, input.stars, row.work_version ?? null, rowOpts);
                  } else if (action.key === "work.rate" && input?.kind === "clear" || action.key === "work.clearRating" || action.key === "work.clear_rating") {
                    bridge.clearWorkRating(row.work_id, row.work_version ?? null, rowOpts);
                  }
                }
              }),
              /* @__PURE__ */ jsx_runtime14.jsx(InspectorPanel, {
                store: bridge.stores.inspector,
                actionCenter: actions,
                onIntent: (intent) => {
                  bridge.handleInspectorIntent(intent);
                },
                onRateWork: (workId, stars, expectedVersion) => {
                  const snap = bridge.stores.inspector.getSnapshot();
                  const rowId = snap.target?.row_id ?? null;
                  const previousRating100 = snap.detail?.rating100;
                  bridge.rateWork(workId, stars, expectedVersion ?? null, {
                    ...rowId ? { rowId } : {},
                    ...previousRating100 !== undefined ? { previousRating100 } : {}
                  });
                },
                onClearWorkRating: (workId, expectedVersion) => {
                  const snap = bridge.stores.inspector.getSnapshot();
                  const rowId = snap.target?.row_id ?? null;
                  const previousRating100 = snap.detail?.rating100;
                  bridge.clearWorkRating(workId, expectedVersion ?? null, {
                    ...rowId ? { rowId } : {},
                    ...previousRating100 !== undefined ? { previousRating100 } : {}
                  });
                },
                onReloadConflict: () => {
                  const snap = bridge.stores.inspector.getSnapshot();
                  bridge.reloadConflict(snap.target?.work_id ?? null);
                },
                canWriteRating,
                writeDisabledReason
              })
            ]
          }),
          showActivity && /* @__PURE__ */ jsx_runtime14.jsx(ExtensionJobsActivityPanel, {
            bridge,
            compact: true
          })
        ]
      })
    ]
  });
}
function resolveChromeApi() {
  return globalThis.chrome;
}
function mountExtensionSharedPanels({
  doc = globalThis.document,
  win = globalThis.window,
  api = resolveChromeApi(),
  bridge: providedBridge,
  isSidePanel: explicitSidePanel,
  syncInitial = true
} = {}) {
  const isSidePanel = explicitSidePanel ?? (() => {
    try {
      return new URLSearchParams(win?.location?.search ?? "").get("view") === "sidepanel";
    } catch {
      return false;
    }
  })();
  const openLibraryTab = () => {
    const libraryBtn = doc?.getElementById?.("tab-btn-library");
    if (libraryBtn && !libraryBtn.hidden) {
      libraryBtn.click();
    }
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
    if (!container)
      return;
    const root = import_client.createRoot(container);
    root.render(element);
    roots.push(root);
  };
  mountInto("shared-popup-connection-root", import_react17.default.createElement(PopupConnectionStatus, { bridge }));
  mountInto("shared-jobs-activity-root", import_react17.default.createElement(PopupSharedJobsPanel, { bridge, compact: true }));
  if (isSidePanel) {
    mountInto("shared-rating-workspace-root", import_react17.default.createElement(SidePanelWorkspace, { bridge }));
  }
  let unmounted = false;
  const unmount = () => {
    if (unmounted)
      return;
    unmounted = true;
    for (const root of roots) {
      try {
        root.unmount();
      } catch {}
    }
    roots.length = 0;
    if (ownsBridge) {
      bridge.destroy();
    }
  };
  win?.addEventListener?.("pagehide", unmount, { once: true });
  if (syncInitial) {
    bridge.resync({ reconnect: false });
  }
  return {
    bridge,
    isSidePanel,
    unmount,
    resync: () => bridge.resync({ reconnect: true })
  };
}
if (typeof window !== "undefined" && typeof document !== "undefined" && typeof Element !== "undefined" && typeof resolveChromeApi() !== "undefined" && document.getElementById("shared-jobs-activity-root") instanceof Element) {
  mountExtensionSharedPanels();
}
var export_React = import_react17.default;
var export_createRoot = import_client.createRoot;
var export_flushSync = import_react_dom.flushSync;

export {
  ActionBarPanel,
  BatchSummaryCard,
  CapabilityButton,
  CapabilityGate,
  EmptyState,
  InspectorPanel,
  JobsActivityPanel,
  PopupConnectionStatus,
  PopupSharedJobsPanel,
  ProgressRow,
  RatingControl,
  RatingWorkspacePanel,
  export_React as React,
  SidePanelWorkspace,
  StatusBadge,
  ViewBrowserPanel,
  connectionPhaseToStatus,
  createExtensionPanelBridge,
  createMemoryStoreAdapter,
  export_createRoot as createRoot,
  describeHostCapabilities,
  describeRating100,
  export_flushSync as flushSync,
  jobRowToProgressSnapshot,
  mountExtensionSharedPanels,
  resolveDistinctBatchFileCount,
  resolveDistinctBatchWorkCount,
  syncCommitStateToStatus,
  useSnapshotStore
};
