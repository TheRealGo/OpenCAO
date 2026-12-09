use framework "Foundation"
use scripting additions

on open location workURL
    try
        set info to current application's NSBundle's mainBundle()'s infoDictionary()
        set task to current application's NSTask's alloc()'s init()
        task's setLaunchPath:(info's objectForKey:"CAOPython")
        set argumentsList to (info's objectForKey:"CAOArguments")'s arrayByAddingObject:workURL
        task's setArguments:argumentsList
        task's setStandardOutput:(current application's NSFileHandle's fileHandleWithNullDevice())
        task's setStandardError:(current application's NSFileHandle's fileHandleWithNullDevice())
        task's |launch|()
    on error
        display alert "セッションを開けませんでした" message "このMacのCAO起動用アプリを再登録してください。"
    end try
end open location
