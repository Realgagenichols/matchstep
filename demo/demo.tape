# Records a real run of the comparison. Nothing on screen is scripted output.
#
# From the repository root, once `hack/dev-cluster.sh up` has finished:
#   vhs demo/demo.tape

Output assets/demo.gif

Set Shell "bash"
Set FontSize 19
Set Width 1240
Set Height 690
Set Padding 26
Set Margin 16
Set MarginFill "#101B2D"
Set BorderRadius 10
Set WindowBar Colorful
Set Theme "Catppuccin Mocha"
Set TypingSpeed 25ms
Set Framerate 12
Set PlaybackSpeed 2.5

Hide
Type "go build -o bin/compare ./demo/compare; export PATH=$PWD/bin:$PATH PS1='❯ '; clear"
Enter
Sleep 8s
Show

Type "compare   # upgrade the same three services twice, under the same load"
Enter
Wait+Screen@240s /matchstep +\d+ +\d+ +\d+ +\d+s/
Sleep 12s
