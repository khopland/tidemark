import * as React from 'react';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';

/** Asks before something is done that can't be undone, or that a reason can be given for. */
export function ActionDialog({
  children,
  title,
  description,
  confirm,
  destructive = false,
  input,
  onConfirm,
}: {
  /** The button that opens it. */
  children: React.ReactElement;
  title: string;
  description: React.ReactNode;
  confirm: string;
  destructive?: boolean;
  input?: { label: string; placeholder?: string };
  onConfirm: (text: string) => void;
}) {
  const [open, setOpen] = React.useState(false);
  const [text, setText] = React.useState('');
  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        setText('');
      }}
    >
      <DialogTrigger asChild>{children}</DialogTrigger>
      <DialogContent className="max-w-md">
        <form
          className="space-y-4"
          onSubmit={(e) => {
            e.preventDefault();
            onConfirm(text.trim());
            setOpen(false);
          }}
        >
          <DialogHeader className="space-y-2 pr-6">
            <DialogTitle>{title}</DialogTitle>
            <DialogDescription>{description}</DialogDescription>
          </DialogHeader>
          {input && (
            <label className="block space-y-1.5 text-xs font-medium">
              <span>{input.label}</span>
              <Input value={text} onChange={(e) => setText(e.target.value)} placeholder={input.placeholder} autoFocus />
            </label>
          )}
          <DialogFooter>
            <DialogClose asChild>
              <Button type="button" variant="outline">
                Cancel
              </Button>
            </DialogClose>
            <Button type="submit" variant={destructive ? 'destructive' : 'default'}>
              {confirm}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
