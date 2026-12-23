import assert from 'node:assert/strict';
import { test } from 'node:test';
import { extendNameMapping, ignoreOtherColumns, mappedNames } from '../dist/name-mapping.js';

const entry = (id, name, fields) => ({ 'field-id': id, names: [name], ...(fields && { fields }) });

test('keeps the names of dropped columns while nothing else uses them', () => {
  const older = [entry(1, 'a'), entry(2, 'b', [entry(4, 'x'), entry(5, 'y')]), entry(3, 'c')];
  const current = [entry(2, 'b', [entry(4, 'x')]), entry(6, 'c')];
  assert.deepEqual(extendNameMapping(current, older), [
    entry(2, 'b', [entry(4, 'x'), entry(5, 'y')]),
    entry(6, 'c'),
    entry(1, 'a'),
  ]);
});

test('maps the columns that only a file has to IDs outside of the table', () => {
  const column = (name, children = []) => ({ name, children });
  const mapping = [entry(1, 'a'), entry(2, 's', [entry(3, 'x')])];
  assert.equal(ignoreOtherColumns(mapping, [column('a'), column('s', [column('x')])]), mapping);
  const extended = ignoreOtherColumns(mapping, [
    column('a'),
    column('s', [column('x'), column('hidden')]),
    column('_row_id'),
  ]);
  const names = mappedNames(extended);
  assert.deepEqual([...names.values()].sort(), ['_row_id', 'a', 'hidden', 's', 'x']);
  for (const [id, name] of names) {
    assert.equal(id > 1_999_999_999, name === '_row_id' || name === 'hidden');
  }
  assert.equal(ignoreOtherColumns(extended, [column('_row_id')]), extended);
});
