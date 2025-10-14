# Development Agents Guide

## Purpose
This document defines the coding standards, tools, and workflows that all AI agents must follow when working on this codebase.

## Code Quality Standards

### JavaScript/TypeScript Stack
**Required Tools:**
- **ESLint** - Code linting and quality checks
- **Prettier** - Code formatting
- **Combined** - Use both tools together

**Configuration Reference:**
```json
// .eslintrc.js example
module.exports = {
  extends: ['eslint:recommended', 'prettier'],
  plugins: ['prettier'],
  rules: {
    'prettier/prettier': 'error'
  }
}

// .prettierrc example
{
  "semi": true,
  "singleQuote": true,
  "tabWidth": 2,
  "trailingComma": "es5"
}
