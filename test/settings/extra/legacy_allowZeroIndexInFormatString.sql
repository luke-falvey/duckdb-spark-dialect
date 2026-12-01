-- format_string / printf with argument index 0 (%0$): an analysis error for a literal format unless the legacy setting
-- is on (then java.util.Formatter fails when the query runs); a format from a column or an expression always fails at
-- run time; %%0$ contains %0$ too; negative controls

SELECT printf('%0$s', 'a');

SELECT format_string('%1$s %0$s', 'a');

SELECT format_string('%%0$s', 'a');

SELECT upper(format_string('%0$d', 1));

SELECT format_string(x, 'a') FROM VALUES ('%0$s') t(x);

SELECT format_string(concat('%0', '$s'), 'a');

SELECT format_string(x, y) FROM VALUES ('%1$s-%2$s', 'a') t(x, y);

SELECT format_string('%1$s-%2$s', 'a', 'b'), printf('%10$s', 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
