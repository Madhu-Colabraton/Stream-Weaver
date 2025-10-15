/**
 * Simple greeting helper that can be reused by small front-end experiments.
 * Keeping a minimal module here ensures ESLint and Prettier have concrete
 * source files to act on when the repository does not yet ship a JS build.
 */
export const greet = (name = 'there') => `Hello, ${name}!`;
