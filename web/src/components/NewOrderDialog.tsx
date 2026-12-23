"use client";

import { useEffect, useRef, useState } from "react";
import { X, Loader2 } from "lucide-react";

interface NewOrderDialogProps {
  open: boolean;
  stockSKUs: string[];
  onClose: () => void;
  onSubmit: (payload: {
    buyer_name: string;
    buyer_phone: string;
    item_name: string;
    fabric_sku: string;
    quantity: number;
    unit_price_rupees: number;
    due_in_days: number;
  }) => Promise<void>;
}

export function NewOrderDialog({
  open,
  stockSKUs,
  onClose,
  onSubmit,
}: NewOrderDialogProps) {
  const dialogRef = useRef<HTMLDialogElement>(null);
  const [buyerName, setBuyerName] = useState("Sohan Exports");
  const [itemName, setItemName] = useState("Embroidered Cotton Kurta");
  const [fabricSKU, setFabricSKU] = useState(stockSKUs[0] || "cambric-ivory");
  const [quantity, setQuantity] = useState("200");
  const [price, setPrice] = useState("460");
  const [dueDays, setDueDays] = useState("28");
  const [busy, setBusy] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  useEffect(() => {
    if (stockSKUs.length > 0 && !stockSKUs.includes(fabricSKU)) {
      setFabricSKU(stockSKUs[0]);
    }
  }, [stockSKUs, fabricSKU]);

  useEffect(() => {
    const dlg = dialogRef.current;
    if (!dlg) return;
    if (open && !dlg.open) {
      setErrorMsg(null);
      dlg.showModal();
    }
    if (!open && dlg.open) dlg.close();
  }, [open]);

  // Light-dismiss fallback for browsers without native <dialog closedby="any">
  useEffect(() => {
    const dlg = dialogRef.current;
    if (!dlg || "closedBy" in HTMLDialogElement.prototype) return;
    const onClick = (event: MouseEvent) => {
      if (event.target !== dlg) return;
      const rect = dlg.getBoundingClientRect();
      const inside =
        rect.top <= event.clientY &&
        event.clientY <= rect.top + rect.height &&
        rect.left <= event.clientX &&
        event.clientX <= rect.left + rect.width;
      if (!inside) dlg.close();
    };
    dlg.addEventListener("click", onClick);
    return () => dlg.removeEventListener("click", onClick);
  }, []);

  async function handleFormSubmit(e: React.FormEvent) {
    e.preventDefault();
    setBusy(true);
    setErrorMsg(null);
    try {
      await onSubmit({
        buyer_name: buyerName.trim(),
        buyer_phone: "+91-98300-99001",
        item_name: itemName.trim(),
        fabric_sku: fabricSKU,
        quantity: Number(quantity) || 200,
        unit_price_rupees: Number(price) || 460,
        due_in_days: Number(dueDays) || 28,
      });
      onClose();
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Could not place order");
    } finally {
      setBusy(false);
    }
  }

  return (
    <dialog
      ref={dialogRef}
      {...({ closedby: "any" } as Record<string, string>)}
      aria-labelledby="new-order-title"
      onClose={onClose}
      className="kedon-modal m-auto w-[min(480px,calc(100dvw-32px))] overflow-hidden rounded-[22px] border border-[#DEDDD8] bg-white p-0 text-[#0E0E10] shadow-[0_24px_70px_rgba(14,14,16,0.18)]"
    >
      <div className="flex items-start justify-between gap-4 border-b border-[#EFECE6] bg-[#FAF9F7] px-6 py-5">
        <div>
          <p className="font-[family-name:var(--font-geist-mono)] text-[10.5px] uppercase tracking-[0.09em] text-[#001399]">
            ORDER AGENT · START WORKFLOW
          </p>
          <h1
            id="new-order-title"
            className="mt-1 text-xl font-medium tracking-[-0.025em]"
          >
            Place a live factory order
          </h1>
        </div>
        <form method="dialog">
          <button
            type="submit"
            aria-label="Close"
            className="inline-flex h-9 w-9 items-center justify-center rounded-full border border-[#DEDDD8] bg-white text-[#55534D] transition hover:border-[#0E0E10] hover:text-[#0E0E10] cursor-pointer"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        </form>
      </div>

      <form onSubmit={handleFormSubmit} className="grid gap-4 px-6 py-5">
        <div className="grid min-w-0 gap-1.5">
          <label htmlFor="ord-buyer" className="text-xs font-medium text-[#55534D]">
            Buyer
          </label>
          <input
            id="ord-buyer"
            required
            autoFocus
            value={buyerName}
            onChange={(e) => setBuyerName(e.target.value)}
            className="w-full min-w-0 rounded-xl border border-[#DEDDD8] bg-[#FAF9F7] px-3.5 py-2.5 text-sm text-[#0E0E10]"
          />
        </div>

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div className="grid min-w-0 gap-1.5">
            <label htmlFor="ord-item" className="text-xs font-medium text-[#55534D]">
              Garment
            </label>
            <input
              id="ord-item"
              required
              value={itemName}
              onChange={(e) => setItemName(e.target.value)}
              className="w-full min-w-0 rounded-xl border border-[#DEDDD8] bg-[#FAF9F7] px-3.5 py-2.5 text-sm text-[#0E0E10]"
            />
          </div>
          <div className="grid min-w-0 gap-1.5">
            <label htmlFor="ord-sku" className="text-xs font-medium text-[#55534D]">
              Fabric SKU
            </label>
            <select
              id="ord-sku"
              value={fabricSKU}
              onChange={(e) => setFabricSKU(e.target.value)}
              className="w-full min-w-0 rounded-xl border border-[#DEDDD8] bg-[#FAF9F7] px-3.5 py-2.5 text-sm text-[#0E0E10]"
            >
              {(stockSKUs.length ? stockSKUs : ["cambric-ivory", "cotton-printed"]).map(
                (sku) => (
                  <option key={sku} value={sku}>
                    {sku}
                  </option>
                )
              )}
            </select>
          </div>
        </div>

        <div className="grid grid-cols-3 gap-3">
          <div className="grid min-w-0 gap-1.5">
            <label htmlFor="ord-qty" className="text-xs font-medium text-[#55534D]">
              Pieces
            </label>
            <input
              id="ord-qty"
              type="number"
              min={1}
              max={100000}
              required
              value={quantity}
              onChange={(e) => setQuantity(e.target.value)}
              className="w-full min-w-0 rounded-xl border border-[#DEDDD8] bg-[#FAF9F7] px-3 py-2.5 font-[family-name:var(--font-geist-mono)] text-sm text-[#0E0E10]"
            />
          </div>
          <div className="grid min-w-0 gap-1.5">
            <label htmlFor="ord-price" className="text-xs font-medium text-[#55534D]">
              Rate (₹)
            </label>
            <input
              id="ord-price"
              type="number"
              min={1}
              max={1000000}
              required
              value={price}
              onChange={(e) => setPrice(e.target.value)}
              className="w-full min-w-0 rounded-xl border border-[#DEDDD8] bg-[#FAF9F7] px-3 py-2.5 font-[family-name:var(--font-geist-mono)] text-sm text-[#0E0E10]"
            />
          </div>
          <div className="grid min-w-0 gap-1.5">
            <label htmlFor="ord-due" className="text-xs font-medium text-[#55534D]">
              Due (days)
            </label>
            <input
              id="ord-due"
              type="number"
              min={1}
              max={365}
              required
              value={dueDays}
              onChange={(e) => setDueDays(e.target.value)}
              className="w-full min-w-0 rounded-xl border border-[#DEDDD8] bg-[#FAF9F7] px-3 py-2.5 font-[family-name:var(--font-geist-mono)] text-sm text-[#0E0E10]"
            />
          </div>
        </div>

        {errorMsg && (
          <div
            role="alert"
            className="rounded-xl border border-[#0E0E10]/20 bg-[#F2F1EE] px-3.5 py-2.5 text-xs text-[#0E0E10]"
          >
            {errorMsg}
          </div>
        )}

        <div className="mt-2 flex items-center justify-end gap-2 border-t border-[#EFECE6] pt-4">
          <button
            type="button"
            onClick={onClose}
            className="rounded-full border border-[#DEDDD8] bg-white px-4 py-2 text-xs font-medium text-[#55534D] hover:border-[#0E0E10] hover:text-[#0E0E10] cursor-pointer"
          >
            Cancel
          </button>
          <button
            type="submit"
            disabled={busy}
            className="inline-flex items-center gap-1.5 rounded-full bg-[#001399] px-5 py-2 text-xs font-medium text-white transition hover:bg-[#1B2DB3] disabled:opacity-50 cursor-pointer"
          >
            {busy && <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />}
            Start order
          </button>
        </div>
      </form>
    </dialog>
  );
}
