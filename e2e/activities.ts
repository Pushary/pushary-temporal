export const refunds: { customerId: string; amount: number; paymentKey: string }[] = []

export async function issueRefund(customerId: string, amount: number, paymentKey: string) {
  refunds.push({ customerId, amount, paymentKey })
}
