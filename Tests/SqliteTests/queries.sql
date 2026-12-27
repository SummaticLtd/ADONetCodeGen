-- EventsSince(@child INTEGER, @since INTEGER)
SELECT item, time, score FROM event
WHERE child = @child AND time > @since
ORDER BY time;

-- CountByItem(@child INTEGER) -> (count INTEGER, best REAL NULL)
SELECT item, count(*) AS count, max(score) AS best FROM event
WHERE child = @child
GROUP BY item
ORDER BY item;

-- ChildrenWithEvents() -> (name TEXT)
SELECT c.name, e.item FROM child c LEFT JOIN event e ON e.child = c.id ORDER BY c.id;

-- LatestEvent() -> (time INTEGER NULL)
SELECT item, max(time) AS time FROM event;

-- SetScore(@id INTEGER, @score REAL NULL)
UPDATE event SET score = @score WHERE id = @id;

-- DeleteEvents(@child INTEGER)
DELETE FROM event WHERE child = @child RETURNING id;
