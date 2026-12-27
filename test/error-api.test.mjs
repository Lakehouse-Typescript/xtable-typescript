import assert from 'node:assert/strict';
import { test } from 'node:test';
import { XTableError, isXTableError } from 'xtable-typescript/errors';

test('XTableError matches by class and code', () => {
  const error = new XTableError('TARGET_CHANGED', 'Mirror changed');
  assert.equal(isXTableError(error, 'other'), false);
  assert.equal(isXTableError(error, 'other', 'TARGET_CHANGED'), true);
  assert.ok(isXTableError(error, 'TARGET_CHANGED'));
  assert.ok(isXTableError(error));
  assert.equal(isXTableError({ code: 'TARGET_CHANGED' }), false);
  assert.equal(isXTableError(null), false);
});
