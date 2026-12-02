-- The caller owns two windows on a disposable signed volume. Only confirm a
-- dialog that names the single selected file and offers deletion and cancel.
use framework "Foundation"
use scripting additions

on resolvedPath(locator)
    if locator is missing value then return missing value
    set locationURL to current application's NSURL's URLWithString:locator
    if locationURL is missing value then return missing value
    set pathURL to locationURL's filePathURL()
    if pathURL is missing value then return missing value
    set pathValue to pathURL's URLByResolvingSymlinksInPath()'s |path|()
    if pathValue is missing value then return missing value
    return pathValue as text
end resolvedPath

on canonicalPath(pathText)
    set locationURL to current application's NSURL's fileURLWithPath:pathText
    return (locationURL's URLByResolvingSymlinksInPath()'s |path|()) as text
end canonicalPath

on checkFolder(wid, folderPath)
    set wantedPath to my canonicalPath(folderPath)
    repeat 80 times
        tell application "Finder"
            if not (exists Finder window id wid) then error "owned Finder window closed"
            try
                set locator to URL of target of Finder window id wid
            on error number n
                if n is not in {-8058, -1728} then error number n
                set locator to missing value
            end try
        end tell
        set actual to my resolvedPath(locator)
        if actual is not missing value then
            if actual is wantedPath then return
            if actual does not contain "/.weft-publish-generation-" then
                set detail to "outside fixture mount"
                if actual contains "/td." or actual starts with "/Volumes/mount" then set detail to actual
                if actual is "/" then set detail to "filesystem root"
                if actual is (current application's NSHomeDirectory() as text) then set detail to "home"
                if actual starts with "/.file/" then set detail to "file reference"
                if actual is "missing value" then set detail to "no filesystem path"
                error ("owned Finder window moved from " & folderPath & " to " & detail)
            end if
        end if
        delay 0.1
    end repeat
    error "owned Finder window did not resolve the original folder"
end checkFolder

on pickFile(wid, folderPath, leaf)
    my checkFolder(wid, folderPath)
    tell application "Finder"
        activate
        set w to Finder window id wid
        if collapsed of w then set collapsed of w to false
        repeat 80 times
            if (id of front Finder window) is wid then exit repeat
            set index of w to 1
            delay 0.1
        end repeat
        if (id of front Finder window) is not wid then error ("owned Finder window " & wid & " did not come forward; front ID " & (id of front Finder window))
        repeat 80 times
            if (id of front Finder window) is not wid then error "window changed while selecting"
            my checkFolder(wid, folderPath)
            try
                set selection to {file leaf of w}
                set picked to selection
                if (count of picked) is 1 then
                    set pickedPath to my resolvedPath(URL of item 1 of picked)
                    if pickedPath is not missing value then
                        if pickedPath is not (my canonicalPath(folderPath & "/" & leaf)) or (name of item 1 of picked) is not leaf then error "unexpected selected file"
                        return
                    end if
                end if
                if (count of picked) > 1 then error "ambiguous Finder selection"
            on error textMessage number n
                if n is not in {-1728, -8058} then error textMessage number n
            end try
            delay 0.1
        end repeat
        error "file did not become selectable in the owned window"
    end tell
end pickFile

on namesLeaf(messages, leaf)
    if leaf is "" then return false
    repeat with lineText in messages
        set wordsOnScreen to lineText as text
        repeat with pair in {{"“", "”"}, {"「", "」"}, {quote, quote}}
            if wordsOnScreen contains ((item 1 of pair) & leaf & (item 2 of pair)) then return true
        end repeat
    end repeat
    return false
end namesLeaf

on pressChoice(actionName, leaf, sibling)
    tell application "System Events" to tell process "Finder"
        if not frontmost then error "Finder lost focus"
        if (exists sheet 1 of front window) or (subrole of front window) is in {"AXDialog", "AXSystemDialog"} then error "unexpected dialog before Delete"
        key code 51 using command down
        repeat 80 times
            if not frontmost then error "Finder lost focus while confirming"
            set panel to missing value
            if exists sheet 1 of front window then
                set panel to sheet 1 of front window
            else if (subrole of front window) is in {"AXDialog", "AXSystemDialog"} then
                set panel to front window
            end if
            if panel is not missing value then
                set messages to value of every static text of panel
                set buttonNames to name of every button of panel
                set cancelName to missing value
                set deleteName to missing value
                repeat with buttonName in buttonNames
                    set labelText to buttonName as text
                    if labelText is in {"取消", "Cancel"} then set cancelName to labelText
                    if labelText is in {"删除", "立即删除", "Delete", "Delete Immediately"} then set deleteName to labelText
                end repeat
                if (count buttonNames) is 2 and cancelName is not missing value and deleteName is not missing value then
                    if my namesLeaf(messages, sibling) then
                        click button cancelName of panel
                        error "Finder asked to delete the other fixture member"
                    else if my namesLeaf(messages, leaf) then
                        if actionName is "confirm" then
                            click button deleteName of panel
                        else
                            click button cancelName of panel
                        end if
                        return
                    end if
                end if
            end if
            delay 0.1
        end repeat
        error "the selected file's deletion dialog was not identified"
    end tell
end pressChoice

on run argv
    set {actionName, folderPath, ownedID, leaf, sibling} to argv
    with timeout of 20 seconds
        tell application "Finder"
            if actionName is "open" then
                set folderAlias to (POSIX file folderPath) as alias
                set prior to id of every Finder window
                set w to make new Finder window to folderAlias
                if prior contains (id of w) then error "expected a new Finder window"
                set current view of w to list view
                return id of w
            end if
            set wid to ownedID as integer
            if actionName is "close" then
                close Finder window id wid
                return wid
            end if
        end tell
        my pickFile(wid, folderPath, leaf)
        if actionName is in {"cancel", "confirm"} then
            my pressChoice(actionName, leaf, sibling)
        else if actionName is not "select" then
            error "unknown Finder action"
        end if
        return wid
    end timeout
end run
