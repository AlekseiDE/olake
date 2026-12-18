// Package sample has a line of every kind the coverage table tells apart. cover.txt is its cover profile from two
// test binaries, one that calls grade(95) and one that calls nothing. Its last three blocks are made up.
package sample

var top = func() int {
	return 90
}()

func grade(score int) (letter string) {

	// left out: a blank line, a comment, a lone brace, and the first and last line of this block
	/*
		counted: a line inside a block comment
	*/
	{
		letter += "-"
	}
	fail := func() string { return "F" }
	if score < 10 {
		return fail()
	}
	if score > top {
		letter += "A"
	} else {
		letter += "B"
	}
	letter += "!"
	return letter
}
