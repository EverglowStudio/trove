// Chrome grants website access once. Collection still checks its exact declared
// origins, APIs, account binding and selected tab before reading any material.
export const HTTP_SITE_ORIGINS = Object.freeze(["http://*/*", "https://*/*"]);

export function sitePermissionRequest() {
  return { origins: [...HTTP_SITE_ORIGINS], permissions: ["cookies", "webRequest"] };
}
