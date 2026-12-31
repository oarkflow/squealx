package jsonbq

// And combines conditions with AND. Nil conditions are ignored; And with
// no effective conditions is TRUE, never an empty (invalid) fragment.
func And(conds ...Condition) Condition {
	return logicalJoin(conds, " AND ", "TRUE")
}

// Or combines conditions with OR. Nil conditions are ignored; Or with no
// effective conditions is FALSE.
func Or(conds ...Condition) Condition {
	return logicalJoin(conds, " OR ", "FALSE")
}

func logicalJoin(conds []Condition, op, empty string) Condition {
	effective := make([]Condition, 0, len(conds))
	for _, cond := range conds {
		if cond != nil {
			effective = append(effective, cond)
		}
	}
	return Expr{
		build: func(q *Query, columnName string) {
			if len(effective) == 0 {
				q.sql.WriteString(empty)
				return
			}
			if len(effective) == 1 {
				effective[0].Build(q, columnName)
				return
			}
			q.sql.WriteString("(")
			for i, c := range effective {
				if i > 0 {
					q.sql.WriteString(op)
				}
				c.Build(q, columnName)
			}
			q.sql.WriteString(")")
		},
	}
}

// Not negates a condition. Not(nil) is TRUE.
func Not(cond Condition) Condition {
	return Expr{
		build: func(q *Query, columnName string) {
			if cond == nil {
				q.sql.WriteString("TRUE")
				return
			}
			q.sql.WriteString("NOT (")
			cond.Build(q, columnName)
			q.sql.WriteString(")")
		},
	}
}
